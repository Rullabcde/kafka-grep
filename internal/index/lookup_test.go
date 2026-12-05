package index

import (
	"context"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"

	"kafkagrep/internal/kafkatest"
)

// indexValues stores entries for the first n records of partition 0, as an
// indexer that has got that far would.
func indexValues(t *testing.T, s *Store, brokers []string, n int) {
	t.Helper()
	d, err := admin(t, brokers).ListTopics(context.Background(), "t")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Reset("t", Meta{TopicID: d["t"].ID.String(), Field: "id"}); err != nil {
		t.Fatal(err)
	}
	var entries []Entry
	for i := range n {
		entries = append(entries, at(fmt.Sprintf("id-%d", i), 0, int64(i), int64(i)))
	}
	if err := s.Put("t", 0, int64(n), entries, 0); err != nil {
		t.Fatal(err)
	}
}

func doLookup(t *testing.T, s *Store, brokers []string, id string) LookupResult {
	t.Helper()
	res, err := Lookup(context.Background(), s, brokers, LookupRequest{Topic: "t", Field: "id", ID: id, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func setup(t *testing.T, values []string, indexed int) (*Store, []string) {
	t.Helper()
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, values...)
	s := open(t, t.TempDir())
	indexValues(t, s, b, indexed)
	return s, b
}

func TestLookupIndexHit(t *testing.T) {
	s, b := setup(t, values(0, 20), 20)
	res := doLookup(t, s, b, "id-7")
	if len(res.Matches) != 1 || res.Matches[0].Offset != 7 || res.Source != "index" || !res.Indexed || res.MayHaveNewer || len(res.Checked) != 0 {
		t.Fatalf("%+v", res)
	}
	if res.Matches[0].MatchedField != "id" {
		t.Fatalf("matched field %q", res.Matches[0].MatchedField)
	}
}

func TestLookupNewerInTailWins(t *testing.T) {
	s, b := setup(t, append(values(0, 10), `{"id":"id-3","v":2}`), 10)
	res := doLookup(t, s, b, "id-3")
	if len(res.Matches) != 1 || res.Matches[0].Offset != 10 || res.Source != "scan" {
		t.Fatalf("%+v", res)
	}
	res, err := Lookup(context.Background(), s, b, LookupRequest{Topic: "t", Field: "id", ID: "id-3", Limit: 5})
	if err != nil || len(res.Matches) != 2 || res.Matches[0].Offset != 10 || res.Matches[1].Offset != 3 || res.Source != "index+scan" {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestLookupBackfillingReportsMayHaveNewer(t *testing.T) {
	s, b := setup(t, values(0, TailThreshold+50), 10)
	res := doLookup(t, s, b, "id-3")
	if len(res.Matches) != 1 || res.Source != "index" || !res.MayHaveNewer || len(res.Checked) != 0 {
		t.Fatalf("%+v", res)
	}
	// Not indexed yet: the unindexed range is scanned.
	res = doLookup(t, s, b, "id-200")
	if len(res.Matches) != 1 || res.Matches[0].Offset != 200 || res.MayHaveNewer {
		t.Fatalf("%+v", res)
	}
}

func TestLookupMissScansOnlyUnindexed(t *testing.T) {
	s, b := setup(t, values(0, 30), 25)
	res := doLookup(t, s, b, "nope")
	if len(res.Matches) != 0 || res.Matches == nil || len(res.Checked) != 1 || res.Checked[0].Start != 25 || res.Checked[0].End != 30 {
		t.Fatalf("%+v", res)
	}
}

func TestLookupStaleEntry(t *testing.T) {
	s, b := setup(t, values(0, 10), 10)
	// Points at a record that holds another id, as after compaction.
	if err := s.Put("t", 0, 10, []Entry{at("ghost", 0, 2, 2)}, 0); err != nil {
		t.Fatal(err)
	}
	if res := doLookup(t, s, b, "ghost"); len(res.Matches) != 0 {
		t.Fatalf("%+v", res)
	}
	if len(lookup(t, s, "t", "ghost")) != 0 {
		t.Fatal("stale entry kept")
	}
	offsets := make(kadm.Offsets)
	offsets.AddOffset("t", 0, 5, -1)
	if _, err := admin(t, b).DeleteRecords(context.Background(), offsets); err != nil {
		t.Fatal(err)
	}
	if res := doLookup(t, s, b, "id-1"); len(res.Matches) != 0 || len(lookup(t, s, "t", "id-1")) != 0 {
		t.Fatalf("retention: %+v", res)
	}
}

func TestLookupUnindexedTopic(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, values(0, 10)...)
	for _, s := range []*Store{nil, open(t, t.TempDir())} {
		res := doLookup(t, s, b, "id-4")
		if len(res.Matches) != 1 || res.Indexed || res.Source != "scan" {
			t.Fatalf("%+v", res)
		}
	}
}

func TestLookupFieldDiffersFromIndex(t *testing.T) {
	s, b := setup(t, values(0, 10), 10)
	res, err := Lookup(context.Background(), s, b, LookupRequest{Topic: "t", Field: "alt", ID: "alt-4", Limit: 1})
	if err != nil || len(res.Matches) != 1 || res.Indexed {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestLookupSinceFiltersIndexHits(t *testing.T) {
	s, b := setup(t, values(0, 10), 10)
	res, err := Lookup(context.Background(), s, b, LookupRequest{Topic: "t", Field: "id", ID: "id-4", Limit: 1, FromOffset: 6})
	if err != nil || len(res.Matches) != 0 {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestLookupUnknownTopic(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	if _, err := Lookup(context.Background(), nil, b, LookupRequest{Topic: "zzz", Field: "id", ID: "a", Limit: 1}); err == nil {
		t.Fatal("want error")
	}
}
