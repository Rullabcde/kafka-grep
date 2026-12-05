package scan

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Match struct {
	Topic        string            `json:"topic"`
	Partition    int32             `json:"partition"`
	Offset       int64             `json:"offset"`
	Timestamp    int64             `json:"timestamp_ms"`
	Key          string            `json:"key,omitempty"`
	Value        string            `json:"value,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	MatchedField string            `json:"matched_field,omitempty"`
	MatchedValue string            `json:"matched_value,omitempty"`
}

// NewMatch copies a record into a Match.
func NewMatch(r *kgo.Record, field, target string) Match {
	m := Match{
		Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
		Timestamp: r.Timestamp.UnixMilli(), Key: string(r.Key), Value: string(r.Value),
		MatchedField: field, MatchedValue: target,
	}
	if len(r.Headers) > 0 {
		m.Headers = make(map[string]string, len(r.Headers))
		for _, h := range r.Headers {
			m.Headers[h.Key] = string(h.Value)
		}
	}
	return m
}

type Options struct {
	Brokers    []string
	Topics     []string
	Regex      string
	Since      time.Time
	FromOffset int64
	Ranges     []Range // when set, overrides topic planning
	Limit      int     // <= 0 is unlimited
	Matcher    Matcher

	ChunkRecords int64 // per partition, doubles each round up to maxChunk
	Clients      int
	Workers      int
	IdleTimeout  time.Duration
	Progress     *Progress
}

// Result summarises a run. Checked holds the windows that were read completely.
type Result struct {
	Matches int
	Scanned int64
	Bytes   int64
	Checked []Range
}

// ErrStalled means the broker stopped delivering records before the scan
// reached its end, so the result is incomplete.
var ErrStalled = errors.New("scan stalled: broker stopped delivering records, result is incomplete")

const (
	defaultChunk = 500
	maxChunk     = 200000
)

func (o *Options) defaults(partitions int) {
	if o.ChunkRecords <= 0 {
		o.ChunkRecords = defaultChunk
	}
	if o.Clients <= 0 {
		o.Clients = 4
	}
	o.Clients = min(o.Clients, partitions)
	if o.Workers <= 0 {
		o.Workers = runtime.GOMAXPROCS(0)
	}
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = 30 * time.Second
	}
	if o.Progress == nil {
		o.Progress = NewProgress()
	}
	if o.Matcher == nil {
		o.Matcher = matchAll{}
	}
}

type cursor struct {
	Range
	hi       int64 // everything in [hi, End) has been read
	progress *partProgress
}

type chunk struct {
	*cursor
	lo, next int64
}

type batch struct {
	records []*kgo.Record
	part    *partProgress
}

type engine struct {
	o       Options
	batches chan batch
	pending sync.WaitGroup

	mu    sync.Mutex
	found []Match
	keep  int // newest matches worth keeping this round, 0 is all
}

// Run reads the requested windows newest first. Each round takes one chunk from
// the tail of every partition, emits that round's matches newest first, and
// stops once Limit is reached. On error or cancellation the matches found so
// far are still emitted.
func Run(ctx context.Context, o Options, emit func(Match)) (Result, error) {
	var res Result
	if err := ctx.Err(); err != nil {
		return res, err
	}
	ranges := o.Ranges
	if ranges == nil {
		cl, err := kgo.NewClient(kgo.SeedBrokers(o.Brokers...))
		if err != nil {
			return res, err
		}
		ranges, err = PlanRanges(ctx, cl, o)
		cl.Close()
		if err != nil {
			return res, err
		}
	}
	var live []Range
	for _, r := range ranges {
		if r.Start < r.End {
			live = append(live, r)
		}
	}
	if len(live) == 0 {
		return res, nil
	}
	o.defaults(len(live))

	cursors := make([]*cursor, len(live))
	for i, r := range live {
		cursors[i] = &cursor{Range: r, hi: r.End, progress: o.Progress.register(r.Topic, r.Partition, r.End-r.Start)}
	}
	clients := make([]*kgo.Client, o.Clients)
	for i := range clients {
		cl, err := kgo.NewClient(
			kgo.SeedBrokers(o.Brokers...),
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{}),
			// Transaction markers occupy offsets; without them a scan can
			// never see the end of a transactional partition.
			kgo.KeepControlRecords(),
			// Rolled-back records were never visible to consumers.
			kgo.FetchIsolationLevel(kgo.ReadCommitted()),
			kgo.FetchMaxWait(500*time.Millisecond),
		)
		if err != nil {
			return res, err
		}
		defer cl.Close()
		clients[i] = cl
	}

	e := &engine{o: o, batches: make(chan batch, o.Workers*2)}
	var workers sync.WaitGroup
	for range o.Workers {
		workers.Go(e.work)
	}
	defer func() { close(e.batches); workers.Wait() }()

	size := o.ChunkRecords
	for {
		perClient := make([][]*chunk, len(clients))
		n := 0
		for i, c := range cursors {
			if c.hi <= c.Start {
				continue
			}
			lo := max(c.Start, c.hi-size)
			k := i % len(clients)
			perClient[k] = append(perClient[k], &chunk{cursor: c, lo: lo, next: lo})
			n++
		}
		if n == 0 {
			break
		}
		if o.Limit > 0 {
			e.keep = o.Limit - res.Matches
		}

		err := e.round(ctx, clients, perClient)
		e.pending.Wait()
		for _, m := range e.take() {
			if o.Limit > 0 && res.Matches >= o.Limit {
				break
			}
			res.Matches++
			emit(m)
		}
		if err != nil {
			e.finish(&res, cursors)
			return res, err
		}
		for _, list := range perClient {
			for _, ch := range list {
				ch.hi = ch.lo
				if ch.hi <= ch.Start {
					ch.progress.done.Store(true)
				}
			}
		}
		if o.Limit > 0 && res.Matches >= o.Limit {
			break
		}
		size = min(size*2, max(maxChunk, o.ChunkRecords))
	}
	e.finish(&res, cursors)
	return res, nil
}

func (e *engine) finish(res *Result, cursors []*cursor) {
	res.Scanned = e.o.Progress.scanned.Load()
	res.Bytes = e.o.Progress.bytes.Load()
	for _, c := range cursors {
		if c.hi < c.End {
			res.Checked = append(res.Checked, Range{c.Topic, c.Partition, c.hi, c.End})
		}
	}
}

func (e *engine) round(ctx context.Context, clients []*kgo.Client, perClient [][]*chunk) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var once sync.Once
	var first error
	for i, list := range perClient {
		if len(list) == 0 {
			continue
		}
		wg.Go(func() {
			if err := e.consume(ctx, clients[i], list); err != nil {
				once.Do(func() { first = err; cancel() })
			}
		})
	}
	wg.Wait()
	return first
}

// consume reads every chunk assigned to one client to its end.
func (e *engine) consume(ctx context.Context, cl *kgo.Client, chunks []*chunk) error {
	open := map[partKey]*chunk{}
	assign := map[string]map[int32]kgo.Offset{}
	for _, c := range chunks {
		open[partKey{c.Topic, c.Partition}] = c
		if assign[c.Topic] == nil {
			assign[c.Topic] = map[int32]kgo.Offset{}
		}
		assign[c.Topic][c.Partition] = kgo.NewOffset().At(c.lo)
	}
	cl.AddConsumePartitions(assign)
	defer func() {
		all := map[string][]int32{}
		for t, parts := range assign {
			for p := range parts {
				all[t] = append(all[t], p)
			}
		}
		cl.RemoveConsumePartitions(all)
	}()

	last := time.Now()
	for len(open) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		pollCtx, cancel := context.WithDeadline(ctx, last.Add(e.o.IdleTimeout))
		fetches := cl.PollFetches(pollCtx)
		expired := pollCtx.Err() != nil
		cancel()

		var fatal error
		fetches.EachError(func(t string, p int32, err error) {
			var loss *kgo.ErrDataLoss // retention removed records mid-scan
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &loss) {
				return
			}
			if fatal == nil {
				fatal = fmt.Errorf("fetch %s/%d: %w", t, p, err)
			}
		})
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			c := open[partKey{ftp.Topic, ftp.Partition}]
			if c == nil || len(ftp.Records) == 0 {
				return
			}
			var take []*kgo.Record
			done := false
			for _, r := range ftp.Records {
				if r.Offset < c.next {
					continue
				}
				if r.Offset >= c.hi {
					done = true
					break
				}
				c.next = r.Offset + 1
				last = time.Now()
				if !r.Attrs.IsControl() {
					take = append(take, r)
				}
				if c.next >= c.hi {
					done = true
					break
				}
			}
			if len(take) > 0 {
				e.pending.Add(1)
				e.batches <- batch{take, c.progress}
			}
			if done {
				delete(open, partKey{ftp.Topic, ftp.Partition})
				cl.RemoveConsumePartitions(map[string][]int32{ftp.Topic: {ftp.Partition}})
			}
		})
		if fatal != nil {
			return fatal
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if expired && len(open) > 0 && time.Since(last) >= e.o.IdleTimeout {
			return ErrStalled
		}
	}
	return nil
}

func (e *engine) work() {
	for b := range e.batches {
		var bytes int64
		var hits []Match
		for _, r := range b.records {
			bytes += int64(len(r.Key) + len(r.Value))
			if field, target, ok := e.o.Matcher.Match(r.Key, r.Value, r.Headers); ok {
				hits = append(hits, NewMatch(r, field, target))
			}
		}
		b.part.scanned.Add(int64(len(b.records)))
		e.o.Progress.scanned.Add(int64(len(b.records)))
		e.o.Progress.bytes.Add(bytes)
		if len(hits) > 0 {
			e.mu.Lock()
			e.found = append(e.found, hits...)
			if e.keep > 0 && len(e.found) > 2*e.keep+1000 {
				SortNewestFirst(e.found)
				e.found = e.found[:e.keep]
			}
			e.mu.Unlock()
		}
		e.pending.Done()
	}
}

func (e *engine) take() []Match {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := e.found
	e.found = nil
	SortNewestFirst(out)
	return out
}

// SortNewestFirst orders matches by timestamp, then offset, descending.
func SortNewestFirst(m []Match) {
	sort.Slice(m, func(i, j int) bool {
		if m[i].Timestamp != m[j].Timestamp {
			return m[i].Timestamp > m[j].Timestamp
		}
		return m[i].Offset > m[j].Offset
	})
}
