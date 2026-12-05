package index

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafkagrep/internal/config"
	"kafkagrep/internal/scan"
)

// Status is the live state of one topic's index.
type Status struct {
	Topic     string  `json:"topic"`
	Field     string  `json:"field"`
	Indexed   int64   `json:"indexed"`
	Skipped   int64   `json:"skipped"`
	Lag       int64   `json:"lag"`
	Percent   float64 `json:"percent"`
	SizeBytes int64   `json:"size_bytes"`
	Error     string  `json:"error,omitempty"`
}

const (
	maxIDBytes = 1024
	maxBackoff = 30 * time.Second
)

// errReplan restarts the consumer after the topic's layout changed.
var errReplan = errors.New("topic layout changed")

// Indexer follows one topic from its earliest offset.
type Indexer struct {
	store   *Store
	brokers []string
	topic   config.IndexTopic

	refresh, prune time.Duration

	mu               sync.Mutex
	pos, starts, end map[int32]int64
	err              string
	ready            bool
}

func NewIndexer(s *Store, brokers []string, t config.IndexTopic) *Indexer {
	if t.Field == "" {
		t.Field = config.DefaultField
	}
	return &Indexer{store: s, brokers: brokers, topic: t, refresh: 30 * time.Second, prune: time.Hour}
}

// Status reports progress. Percent stays 0 until the topic has been read from
// the broker at least once.
func (ix *Indexer) Status() Status {
	m, _ := ix.store.Meta(ix.topic.Topic)
	ix.mu.Lock()
	defer ix.mu.Unlock()
	st := Status{
		Topic: ix.topic.Topic, Field: ix.topic.Field, Indexed: m.Indexed, Skipped: m.Skipped,
		SizeBytes: ix.store.Size(), Error: ix.err,
	}
	if !ix.ready {
		return st
	}
	var done, total int64
	for p, end := range ix.end {
		start := ix.starts[p]
		at := min(max(ix.pos[p], start), end)
		done += at - start
		total += end - start
		st.Lag += end - at
	}
	st.Percent = 100
	if total > 0 {
		st.Percent = 100 * float64(done) / float64(total)
	}
	return st
}

// Run indexes until ctx is cancelled, retrying after errors.
func (ix *Indexer) Run(ctx context.Context) error {
	backoff := time.Second
	for {
		err := ix.session(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errReplan) {
			backoff = time.Second
			continue
		}
		ix.mu.Lock()
		ix.err = fmt.Sprint(err)
		ix.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

type layout struct {
	id           string
	starts, ends map[int32]int64
}

func fetchLayout(ctx context.Context, adm *kadm.Client, t string) (layout, error) {
	var l layout
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	details, err := adm.ListTopics(ctx, t)
	if err != nil {
		return l, fmt.Errorf("list topics: %w", err)
	}
	d, ok := details[t]
	if !ok || d.Err != nil || len(d.Partitions) == 0 {
		return l, fmt.Errorf("topic %q not found", t)
	}
	l = layout{id: d.ID.String(), starts: map[int32]int64{}, ends: map[int32]int64{}}
	starts, err := adm.ListStartOffsets(ctx, t)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return l, fmt.Errorf("start offsets: %w", err)
	}
	// The last stable offset: nothing past it is readable yet.
	ends, err := adm.ListCommittedOffsets(ctx, t)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return l, fmt.Errorf("end offsets: %w", err)
	}
	for p := range d.Partitions {
		s, ok1 := starts.Lookup(t, p)
		e, ok2 := ends.Lookup(t, p)
		if !ok1 || !ok2 {
			return l, fmt.Errorf("no offsets for %s/%d", t, p)
		}
		l.starts[p], l.ends[p] = s.Offset, e.Offset
	}
	return l, nil
}

// prepare discards an index that no longer describes this topic and field, and
// returns where each partition continues.
func (ix *Indexer) prepare(l layout) (map[int32]int64, error) {
	t := ix.topic.Topic
	m, err := ix.store.Meta(t)
	if err != nil {
		return nil, err
	}
	next, err := ix.store.Next(t)
	if err != nil {
		return nil, err
	}
	stale := m.TopicID != l.id || m.Field != ix.topic.Field
	for p, n := range next {
		stale = stale || n > l.ends[p]
	}
	if stale {
		if err := ix.store.Reset(t, Meta{TopicID: l.id, Field: ix.topic.Field}); err != nil {
			return nil, err
		}
		next = map[int32]int64{}
	}
	pos := map[int32]int64{}
	for p, start := range l.starts {
		pos[p] = max(next[p], start)
	}
	return pos, nil
}

func (ix *Indexer) session(ctx context.Context) error {
	meta, err := kgo.NewClient(kgo.SeedBrokers(ix.brokers...))
	if err != nil {
		return err
	}
	defer meta.Close()
	adm := kadm.NewClient(meta)

	l, err := fetchLayout(ctx, adm, ix.topic.Topic)
	if err != nil {
		return err
	}
	pos, err := ix.prepare(l)
	if err != nil {
		return err
	}
	if _, err := ix.store.Prune(ix.topic.Topic, l.starts); err != nil {
		return err
	}
	ix.mu.Lock()
	ix.pos, ix.starts, ix.end, ix.ready, ix.err = maps.Clone(pos), l.starts, l.ends, true, ""
	ix.mu.Unlock()

	assign := map[int32]kgo.Offset{}
	for p, at := range pos {
		assign[p] = kgo.NewOffset().At(at)
	}
	cons, err := kgo.NewClient(
		kgo.SeedBrokers(ix.brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{ix.topic.Topic: assign}),
		kgo.KeepControlRecords(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxWait(500*time.Millisecond),
	)
	if err != nil {
		return err
	}
	defer cons.Close()

	lastRefresh, lastPrune := time.Now(), time.Now()
	for {
		pollCtx, cancel := context.WithTimeout(ctx, ix.refresh)
		fetches := cons.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var fatal error
		fetches.EachError(func(_ string, p int32, err error) {
			var loss *kgo.ErrDataLoss
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &loss) {
				return
			}
			if fatal == nil {
				fatal = fmt.Errorf("fetch %s/%d: %w", ix.topic.Topic, p, err)
			}
		})
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			if len(ftp.Records) == 0 || fatal != nil {
				return
			}
			if err := ix.add(ftp.Partition, ftp.Records); err != nil {
				fatal = err
			}
		})
		if fatal != nil {
			return fatal
		}

		if time.Since(lastRefresh) >= ix.refresh {
			now, err := fetchLayout(ctx, adm, ix.topic.Topic)
			if err != nil {
				return err
			}
			if now.id != l.id || len(now.ends) != len(l.ends) {
				return errReplan
			}
			ix.mu.Lock()
			ix.starts, ix.end, ix.err = now.starts, now.ends, ""
			ix.mu.Unlock()
			if time.Since(lastPrune) >= ix.prune {
				if _, err := ix.store.Prune(ix.topic.Topic, now.starts); err != nil {
					return err
				}
				lastPrune = time.Now()
			}
			lastRefresh = time.Now()
		}
	}
}

// add indexes one partition's records and advances past them.
func (ix *Indexer) add(partition int32, records []*kgo.Record) error {
	var entries []Entry
	skipped := 0
	for _, r := range records {
		if r.Attrs.IsControl() {
			continue
		}
		id, ok := scan.LookupField(r.Value, ix.topic.Field)
		if !ok || id == "" || len(id) > maxIDBytes {
			skipped++
			continue
		}
		entries = append(entries, Entry{id, Position{partition, r.Offset, r.Timestamp.UnixMilli()}})
	}
	next := records[len(records)-1].Offset + 1
	if err := ix.store.Put(ix.topic.Topic, partition, next, entries, skipped); err != nil {
		return err
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.pos[partition] = next
	ix.end[partition] = max(ix.end[partition], next)
	return nil
}
