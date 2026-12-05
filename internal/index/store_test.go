package index

import (
	"strings"
	"testing"
	"time"
)

func open(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func at(id string, p int32, off, ts int64) Entry {
	return Entry{ID: id, Position: Position{p, off, ts}}
}

func lookup(t *testing.T, s *Store, topic, id string) []Position {
	t.Helper()
	got, err := s.Lookup(topic, id)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestStoreRoundTrip(t *testing.T) {
	s := open(t, t.TempDir())
	if err := s.Put("t", 0, 3, []Entry{at("a", 0, 0, 10), at("ab", 0, 1, 11), at("a\x00b", 0, 2, 12)}, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Put("t", 1, 1, []Entry{at("a", 1, 0, 20)}, 2); err != nil {
		t.Fatal(err)
	}
	got := lookup(t, s, "t", "a")
	if len(got) != 2 || got[0] != (Position{1, 0, 20}) || got[1] != (Position{0, 0, 10}) {
		t.Fatalf("got %+v", got)
	}
	if len(lookup(t, s, "other", "a")) != 0 {
		t.Fatal("topics must be separate")
	}
	m, err := s.Meta("t")
	if err != nil || m.Indexed != 4 || m.Skipped != 2 {
		t.Fatalf("meta %+v %v", m, err)
	}
	if err := s.Delete("t", "a", got[0]); err != nil {
		t.Fatal(err)
	}
	if m, _ = s.Meta("t"); len(lookup(t, s, "t", "a")) != 1 || m.Indexed != 3 {
		t.Fatalf("after delete %+v", m)
	}
}

func TestStorePutPersistsNext(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	if err := s.Put("t", 2, 42, []Entry{at("a", 2, 41, 1)}, 0); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = open(t, dir)
	next, err := s.Next("t")
	if err != nil || next[2] != 42 || len(lookup(t, s, "t", "a")) != 1 {
		t.Fatalf("next=%v err=%v", next, err)
	}
}

func TestStorePrune(t *testing.T) {
	s := open(t, t.TempDir())
	_ = s.Put("t", 0, 10, []Entry{at("a", 0, 1, 1), at("b", 0, 5, 1), at("c", 0, 9, 1)}, 0)
	_ = s.Put("t", 1, 2, []Entry{at("d", 1, 1, 1)}, 0)
	n, err := s.Prune("t", map[int32]int64{0: 5})
	if err != nil || n != 1 {
		t.Fatalf("pruned %d %v", n, err)
	}
	m, _ := s.Meta("t")
	if len(lookup(t, s, "t", "a")) != 0 || len(lookup(t, s, "t", "b")) != 1 || len(lookup(t, s, "t", "d")) != 1 || m.Indexed != 3 {
		t.Fatalf("meta %+v", m)
	}
}

func TestStoreReset(t *testing.T) {
	s := open(t, t.TempDir())
	_ = s.Put("t", 0, 10, []Entry{at("a", 0, 1, 1)}, 3)
	if err := s.Reset("t", Meta{TopicID: "x", Field: "id"}); err != nil {
		t.Fatal(err)
	}
	next, _ := s.Next("t")
	if m, _ := s.Meta("t"); len(next) != 0 || len(lookup(t, s, "t", "a")) != 0 || m != (Meta{TopicID: "x", Field: "id"}) {
		t.Fatalf("meta %+v next %v", m, next)
	}
}

func TestOpenLocked(t *testing.T) {
	dir := t.TempDir()
	open(t, dir)
	start := time.Now()
	_, err := Open(dir)
	if err == nil || !strings.Contains(err.Error(), "kg serve") || time.Since(start) > 5*time.Second {
		t.Fatalf("err=%v after %v", err, time.Since(start))
	}
}
