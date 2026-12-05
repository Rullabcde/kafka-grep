package scan

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Range is the offset window [Start, End) of one partition.
type Range struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Start     int64  `json:"start"`
	End       int64  `json:"end"`
}

// ErrNoTopic is returned when the request selects no topic at all.
var ErrNoTopic = errors.New("no topic matched the request")

// Topics resolves an explicit list or a name regex into topic names.
func Topics(ctx context.Context, cl *kgo.Client, names []string, pattern string) ([]string, error) {
	if len(names) > 0 {
		return dedupe(names), nil
	}
	if pattern == "" {
		return nil, ErrNoTopic
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("filter is not valid: topic regex: %w", err)
	}
	all, err := kadm.NewClient(cl).ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}
	var out []string
	for name := range all {
		if re.MatchString(name) {
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return nil, ErrNoTopic
	}
	sort.Strings(out)
	return out, nil
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// PlanRanges turns the requested topics, since time and start offset into the
// offset windows that have to be read.
func PlanRanges(ctx context.Context, cl *kgo.Client, o Options) ([]Range, error) {
	topics, err := Topics(ctx, cl, o.Topics, o.Regex)
	if err != nil {
		return nil, err
	}
	adm := kadm.NewClient(cl)
	details, err := adm.ListTopics(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}
	for _, t := range topics {
		if d, ok := details[t]; !ok || d.Err != nil || len(d.Partitions) == 0 {
			return nil, fmt.Errorf("topic %q not found", t)
		}
	}
	starts, err := adm.ListStartOffsets(ctx, topics...)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("start offsets: %w", err)
	}
	// The last stable offset: nothing past it is readable yet.
	ends, err := adm.ListCommittedOffsets(ctx, topics...)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("end offsets: %w", err)
	}
	// The broker resolves a time to an offset, so older data is never fetched.
	var since kadm.ListedOffsets
	if !o.Since.IsZero() {
		since, err = adm.ListOffsetsAfterMilli(ctx, o.Since.UnixMilli(), topics...)
		if err == nil {
			err = since.Error()
		}
		if err != nil {
			return nil, fmt.Errorf("offsets since %s: %w", o.Since.Format(time.RFC3339), err)
		}
	}

	var out []Range
	for _, t := range topics {
		for p := range details[t].Partitions {
			end, ok := ends.Lookup(t, p)
			if !ok {
				return nil, fmt.Errorf("no end offset for %s/%d", t, p)
			}
			r := Range{Topic: t, Partition: p, End: end.Offset}
			if lo, ok := starts.Lookup(t, p); ok {
				r.Start = lo.Offset
			}
			r.Start = max(r.Start, o.FromOffset)
			if !o.Since.IsZero() {
				at, ok := since.Lookup(t, p)
				if !ok || at.Offset < 0 {
					continue // nothing that recent
				}
				r.Start = max(r.Start, at.Offset)
			}
			if r.Start < r.End {
				out = append(out, r)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic != out[j].Topic {
			return out[i].Topic < out[j].Topic
		}
		return out[i].Partition < out[j].Partition
	})
	return out, nil
}

// ParseSince accepts RFC3339, unix seconds, or a duration back from now
// (1d, 12h, 30m). An empty string is the zero time.
func ParseSince(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 {
		return time.Unix(n, 0), nil
	}
	if days, ok := strings.CutSuffix(s, "d"); ok {
		if n, err := strconv.ParseFloat(days, 64); err == nil && n > 0 {
			return time.Now().Add(-time.Duration(n * float64(24*time.Hour))), nil
		}
	}
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		return time.Now().Add(-d), nil
	}
	return time.Time{}, fmt.Errorf("filter is not valid: since %q (use 1d, 12h, 30m, RFC3339 or unix seconds)", s)
}
