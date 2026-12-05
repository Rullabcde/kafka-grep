package scan

import (
	"sort"
	"sync"
	"sync/atomic"
)

// Progress exposes live scan counts. Safe for concurrent use.
type Progress struct {
	mu      sync.Mutex
	parts   map[partKey]*partProgress
	scanned atomic.Int64
	bytes   atomic.Int64
}

type partKey struct {
	topic     string
	partition int32
}

type partProgress struct {
	total   int64
	scanned atomic.Int64
	done    atomic.Bool
}

type ProgressSnapshot struct {
	Scanned    int64          `json:"scanned"`
	Total      int64          `json:"total"`
	Bytes      int64          `json:"bytes"`
	Partitions []PartSnapshot `json:"partitions"`
}

type PartSnapshot struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Scanned   int64  `json:"scanned"`
	Total     int64  `json:"total"`
	Done      bool   `json:"done"`
}

func NewProgress() *Progress { return &Progress{parts: map[partKey]*partProgress{}} }

func (p *Progress) register(topic string, partition int32, total int64) *partProgress {
	p.mu.Lock()
	defer p.mu.Unlock()
	pp := &partProgress{total: total}
	p.parts[partKey{topic, partition}] = pp
	return pp
}

// Snapshot returns the counts so far. Totals are offset spans, so they are an
// upper bound on compacted or transactional topics.
func (p *Progress) Snapshot() ProgressSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := ProgressSnapshot{Scanned: p.scanned.Load(), Bytes: p.bytes.Load()}
	for k, pp := range p.parts {
		out.Total += pp.total
		out.Partitions = append(out.Partitions, PartSnapshot{
			Topic: k.topic, Partition: k.partition,
			Scanned: pp.scanned.Load(), Total: pp.total, Done: pp.done.Load(),
		})
	}
	sort.Slice(out.Partitions, func(i, j int) bool {
		a, b := out.Partitions[i], out.Partitions[j]
		if a.Topic != b.Topic {
			return a.Topic < b.Topic
		}
		return a.Partition < b.Partition
	})
	return out
}
