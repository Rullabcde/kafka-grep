package index

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafkagrep/internal/scan"
)

// TailThreshold is how many unindexed records are still cheap enough to read
// before answering from the index.
const TailThreshold = 10000

type LookupRequest struct {
	Topic, Field, ID string
	Limit            int // <= 0 is unlimited
	Since            time.Time
	FromOffset       int64
	Progress         *scan.Progress // optional
}

type LookupResult struct {
	Matches      []scan.Match `json:"matches"`
	Source       string       `json:"source"` // index | scan | index+scan
	Checked      []scan.Range `json:"checked"`
	MayHaveNewer bool         `json:"may_have_newer"`
	Indexed      bool         `json:"indexed"`
	Scanned      int64        `json:"scanned"`
	Bytes        int64        `json:"bytes"`
	ElapsedMS    int64        `json:"elapsed_ms"`
}

type finder struct {
	ctx     context.Context
	store   *Store
	brokers []string
	r       LookupRequest
	matcher scan.Matcher
}

// Lookup finds a record by ID: from the index where it covers the topic, and by
// scanning whatever it does not cover. A nil store scans everything.
func Lookup(ctx context.Context, s *Store, brokers []string, r LookupRequest) (LookupResult, error) {
	start := time.Now()
	if r.Progress == nil {
		r.Progress = scan.NewProgress()
	}
	l := finder{ctx: ctx, store: s, brokers: brokers, r: r, matcher: scan.NewIDMatcher(r.Field, r.ID)}
	res, err := l.run()
	if res.Matches == nil {
		res.Matches = []scan.Match{}
	}
	if res.Checked == nil {
		res.Checked = []scan.Range{}
	}
	res.ElapsedMS = time.Since(start).Milliseconds()
	return res, err
}

func (l finder) scanOptions() scan.Options {
	return scan.Options{
		Brokers: l.brokers, Topics: []string{l.r.Topic}, Since: l.r.Since, FromOffset: l.r.FromOffset,
		Limit: l.r.Limit, Matcher: l.matcher, Progress: l.r.Progress,
	}
}

func (l finder) run() (LookupResult, error) {
	var res LookupResult
	if err := l.ctx.Err(); err != nil {
		return res, err
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(l.brokers...))
	if err != nil {
		return res, err
	}
	defer cl.Close()
	full, err := scan.PlanRanges(l.ctx, cl, l.scanOptions())
	if err != nil {
		return res, err
	}

	var layoutNow layout
	if l.store != nil {
		m, err := l.store.Meta(l.r.Topic)
		if err != nil {
			return res, err
		}
		// IDs too long to index can only be found by scanning.
		if m.Field == l.r.Field && len(l.r.ID) <= maxIDBytes {
			if layoutNow, err = fetchLayout(l.ctx, kadm.NewClient(cl), l.r.Topic); err != nil {
				return res, err
			}
			// An index of a deleted and recreated topic points nowhere.
			res.Indexed = m.TopicID == layoutNow.id
		}
	}
	if !res.Indexed {
		res.Source = "scan"
		err := l.scan(&res, full, &res.Matches)
		return res, err
	}

	next, err := l.store.Next(l.r.Topic)
	if err != nil {
		return res, err
	}
	var unindexed []scan.Range
	var behind int64
	for _, r := range full {
		r.Start = max(r.Start, next[r.Partition])
		if r.Start < r.End {
			unindexed = append(unindexed, r)
			behind += r.End - r.Start
		}
	}

	var fromScan, fromIndex []scan.Match
	if behind <= TailThreshold {
		// Cheap enough to read first, so a newer version always wins.
		if err := l.scan(&res, unindexed, &fromScan); err != nil {
			res.Matches, res.Source = fromScan, "scan"
			return res, err
		}
		if l.r.Limit <= 0 || len(fromScan) < l.r.Limit {
			if fromIndex, err = l.fromIndex(layoutNow); err != nil {
				res.Matches, res.Source = fromScan, "scan"
				return res, err
			}
		}
	} else {
		if fromIndex, err = l.fromIndex(layoutNow); err != nil {
			return res, err
		}
		if len(fromIndex) > 0 {
			res.MayHaveNewer = true
		} else if err := l.scan(&res, unindexed, &fromScan); err != nil {
			res.Matches, res.Source = fromScan, "scan"
			return res, err
		}
	}
	res.Matches, res.Source = merge(fromScan, fromIndex, l.r.Limit, len(res.Checked) > 0)
	return res, nil
}

// scan reads ranges and adds what was read to res.
func (l finder) scan(res *LookupResult, ranges []scan.Range, into *[]scan.Match) error {
	if len(ranges) == 0 {
		return nil // nil Ranges would mean "plan the whole topic"
	}
	o := l.scanOptions()
	o.Ranges = ranges
	r, err := scan.Run(l.ctx, o, func(m scan.Match) { *into = append(*into, m) })
	res.Checked = append(res.Checked, r.Checked...)
	res.Scanned, res.Bytes = r.Scanned, r.Bytes
	return err
}

// fromIndex fetches indexed records newest first, forgetting entries whose
// record retention or compaction has removed.
func (l finder) fromIndex(now layout) ([]scan.Match, error) {
	positions, err := l.store.Lookup(l.r.Topic, l.r.ID)
	if err != nil {
		return nil, err
	}
	var out []scan.Match
	for _, p := range positions {
		if l.r.Limit > 0 && len(out) >= l.r.Limit {
			break
		}
		if p.Offset < l.r.FromOffset || (!l.r.Since.IsZero() && p.Timestamp < l.r.Since.UnixMilli()) {
			continue
		}
		if p.Offset >= now.ends[p.Partition] {
			continue
		}
		found := false
		if p.Offset >= now.starts[p.Partition] {
			_, err := scan.Run(l.ctx, scan.Options{
				Brokers: l.brokers, Matcher: l.matcher,
				Ranges: []scan.Range{{Topic: l.r.Topic, Partition: p.Partition, Start: p.Offset, End: p.Offset + 1}},
			}, func(m scan.Match) {
				if m.Offset == p.Offset {
					out, found = append(out, m), true
				}
			})
			if err != nil {
				return out, fmt.Errorf("fetch %s/%d@%d: %w", l.r.Topic, p.Partition, p.Offset, err)
			}
		}
		if !found {
			if err := l.store.Delete(l.r.Topic, l.r.ID, p); err != nil {
				return out, err
			}
		}
	}
	return out, nil
}

// merge combines both sources newest first without duplicates, and names the
// sources that produced the answer.
func merge(fromScan, fromIndex []scan.Match, limit int, scanned bool) ([]scan.Match, string) {
	type pos struct {
		p int32
		o int64
	}
	origin := map[pos]string{}
	var all []scan.Match
	add := func(list []scan.Match, name string) {
		for _, m := range list {
			k := pos{m.Partition, m.Offset}
			if origin[k] == "" {
				origin[k] = name
				all = append(all, m)
			}
		}
	}
	add(fromScan, "scan")
	add(fromIndex, "index")
	scan.SortNewestFirst(all)
	if limit > 0 && len(all) > limit {
		all = all[:limit]
	}
	used := map[string]bool{}
	for _, m := range all {
		used[origin[pos{m.Partition, m.Offset}]] = true
	}
	switch {
	case used["scan"] && used["index"]:
		return all, "index+scan"
	case used["scan"]:
		return all, "scan"
	case used["index"] || !scanned:
		return all, "index"
	}
	return all, "index+scan"
}
