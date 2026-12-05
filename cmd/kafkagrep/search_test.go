package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

// TestMatchRegex memastikan filter regex nama topik bekerja.
func TestMatchRegex(t *testing.T) {
	cases := []struct {
		pattern, name string
		want          bool
	}{
		{"orders|payments", "orders", true},
		{"orders|payments", "payments", true},
		{"orders|payments", "notifications", false},
		{"^order-.*", "order-events", true},
		{"^order-.*", "billing", false},
		{"", "anything", true}, // pattern kosong -> match semua
	}
	for _, c := range cases {
		if got := matchRegex(c.pattern, c.name); got != c.want {
			t.Errorf("matchRegex(%q,%q)=%v want %v", c.pattern, c.name, got, c.want)
		}
	}
}

// TestBuildStartOffset memastikan perhitungan offset awal benar.
func TestBuildStartOffset(t *testing.T) {
	cases := []struct {
		mode   string
		latest int64
		from   int64
		per    int64
		want   int64
	}{
		{"from-start", 1000, 0, 0, 0},
		{"from-end", 1000, 0, 100, 900},
		{"from-end", 1000, 0, 5000, 0}, // per > latest -> clamp 0
		{"from-offset", 1000, 200, 0, 200},
		{"from-offset", 1000, -5, 0, 0},
	}
	for _, c := range cases {
		if got := buildStartOffset(c.mode, c.latest, c.from, c.per); got != c.want {
			t.Errorf("buildStartOffset(%q,%d,%d,%d)=%d want %d", c.mode, c.latest, c.from, c.per, got, c.want)
		}
	}
}

// TestTopicListDedup memastikan list topic tanpa duplikat.
func TestTopicListDedup(t *testing.T) {
	out := dedupe([]string{"a", "b", "a", "c"})
	if strings.Join(out, ",") != "a,b,c" {
		t.Fatalf("dedupe got %v", out)
	}
}

// TestSplitList memastikan parsing daftar.
func TestSplitList(t *testing.T) {
	if got := splitList("a,b, c, ,d"); strings.Join(got, ",") != "a,b,c,d" {
		t.Fatalf("splitList got %v", got)
	}
}

// TestContextCancel memastikan worker berhenti saat context dibatalkan.
func TestContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Tidak ada Kafka; pastikan tidak panic dan mengembalikan error/empty.
	_, _ = SearchBatch(ctx, nil, SearchOptions{
		Brokers: []string{"localhost:9092"},
		Topics:  []string{"no-such-topic"},
		Limit:   1,
	})
}

func TestProgressSnapshot(t *testing.T) {
	p := NewScanProgress()
	p.register("t", 0, 10)
	p.register("t", 1, 5)
	for i := 0; i < 4; i++ {
		p.advance("t", 0)
	}
	p.finish("t", 0)
	s := p.Snapshot()
	if s.Scanned != 4 || len(s.Partitions) != 2 {
		t.Fatalf("snapshot = %+v", s)
	}
	if s.Partitions[0].Scanned != 4 || !s.Partitions[0].Done {
		t.Fatalf("partition 0 = %+v", s.Partitions[0])
	}
}

func TestClassifyError(t *testing.T) {
	cases := map[string]string{
		"topic \"x\" not found":           "topic",
		"dial tcp 10.0.0.1:9092: refused": "broker",
		"filter is not valid: bad regex":  "filter",
		"unexpected internal state":       "internal",
	}
	for msg, want := range cases {
		if got, _ := classifyError(errString(msg)); got != want {
			t.Errorf("classifyError(%q) = %q, want %q", msg, got, want)
		}
	}
}

type errString string

func (e errString) Error() string { return string(e) }

func TestParseSince(t *testing.T) {
	if got := parseSince(""); got != 0 {
		t.Errorf("empty = %d, want 0", got)
	}
	if got := parseSince("2026-01-02T03:04:05Z"); got != 1767323045000 {
		t.Errorf("rfc3339 = %d", got)
	}
	if got := parseSince("1767323045"); got != 1767323045000 {
		t.Errorf("unix seconds = %d", got)
	}
	if got := parseSince("not-a-time"); got != 0 {
		t.Errorf("garbage = %d, want 0", got)
	}
}

func TestParseSinceRelative(t *testing.T) {
	for _, in := range []string{"1d", "12h", "30m"} {
		got := parseSince(in)
		if got <= 0 || got >= time.Now().UnixMilli() {
			t.Errorf("parseSince(%q) = %d, want past timestamp", in, got)
		}
	}
	if got := parseSince("1d"); time.Now().UnixMilli()-got < int64(23*time.Hour/time.Millisecond) {
		t.Errorf("1d resolved too recent: %d", got)
	}
}
