package index

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"kafkagrep/internal/config"
	"kafkagrep/internal/kafkatest"
)

func values(from, to int) []string {
	var out []string
	for i := from; i < to; i++ {
		out = append(out, fmt.Sprintf(`{"id":"id-%d","alt":"alt-%d"}`, i, i))
	}
	return out
}

// startIndexer runs an indexer with short intervals and returns its stop.
func startIndexer(t *testing.T, s *Store, brokers []string, field string) (*Indexer, func()) {
	t.Helper()
	ix := NewIndexer(s, brokers, config.IndexTopic{Topic: "t", Field: field})
	ix.refresh, ix.prune = 100*time.Millisecond, 200*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = ix.Run(ctx) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return ix, stop
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("timed out waiting for " + what)
}

func caughtUp(ix *Indexer, indexed int64) func() bool {
	return func() bool {
		st := ix.Status()
		return st.Indexed == indexed && st.Lag == 0 && st.Percent == 100 && st.Error == ""
	}
}

func admin(t *testing.T, brokers []string) *kadm.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return kadm.NewClient(cl)
}

func TestIndexerBackfillAndTail(t *testing.T) {
	_, b := kafkatest.Cluster(t, 2, "t")
	kafkatest.Produce(t, b, "t", 0, values(0, 50)...)
	s := open(t, t.TempDir())
	ix, _ := startIndexer(t, s, b, "id")
	eventually(t, "backfill", caughtUp(ix, 50))
	kafkatest.Produce(t, b, "t", 1, values(50, 60)...)
	eventually(t, "tail", caughtUp(ix, 60))
	if got := lookup(t, s, "t", "id-55"); len(got) != 1 || got[0].Partition != 1 || got[0].Offset != 5 {
		t.Fatalf("got %+v", got)
	}
}

func TestIndexerResume(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, append(values(0, 20), "not json")...)
	s := open(t, t.TempDir())
	ix, stop := startIndexer(t, s, b, "id")
	eventually(t, "first run", caughtUp(ix, 20))
	stop()
	kafkatest.Produce(t, b, "t", 0, values(20, 40)...)
	ix, _ = startIndexer(t, s, b, "id")
	eventually(t, "resume", caughtUp(ix, 40))
	if st := ix.Status(); st.Skipped != 1 {
		t.Fatalf("resume re-read old records: skipped = %d", st.Skipped)
	}
	if len(lookup(t, s, "t", "id-3")) != 1 || len(lookup(t, s, "t", "id-33")) != 1 {
		t.Fatal("entries missing or duplicated")
	}
}

func TestIndexerSkipsNonJSON(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, `{"id":"a"}`, `plain`, `{"other":1}`, `{"id":""}`)
	s := open(t, t.TempDir())
	ix, _ := startIndexer(t, s, b, "id")
	eventually(t, "index", caughtUp(ix, 1))
	if st := ix.Status(); st.Skipped != 3 || st.SizeBytes == 0 {
		t.Fatalf("status %+v", st)
	}
}

func TestIndexerRetention(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, values(0, 10)...)
	s := open(t, t.TempDir())
	ix, stop := startIndexer(t, s, b, "id")
	eventually(t, "index", caughtUp(ix, 10))
	stop()
	offsets := make(kadm.Offsets)
	offsets.AddOffset("t", 0, 5, -1)
	if _, err := admin(t, b).DeleteRecords(context.Background(), offsets); err != nil {
		t.Fatal(err)
	}
	ix, _ = startIndexer(t, s, b, "id")
	eventually(t, "prune", caughtUp(ix, 5))
	if len(lookup(t, s, "t", "id-0")) != 0 || len(lookup(t, s, "t", "id-7")) != 1 {
		t.Fatal("pruned the wrong entries")
	}
}

func TestIndexerTopicRecreated(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, values(0, 3)...)
	s := open(t, t.TempDir())
	ix, _ := startIndexer(t, s, b, "id")
	eventually(t, "index", caughtUp(ix, 3))
	adm := admin(t, b)
	ctx := context.Background()
	if _, err := adm.DeleteTopics(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	if _, err := adm.CreateTopics(ctx, 1, 1, nil, "t"); err != nil {
		t.Fatal(err)
	}
	// More records than before, so only the topic ID gives it away.
	kafkatest.Produce(t, b, "t", 0, values(100, 105)...)
	eventually(t, "rebuild", caughtUp(ix, 5))
	if len(lookup(t, s, "t", "id-1")) != 0 || len(lookup(t, s, "t", "id-101")) != 1 {
		t.Fatal("old topic entries survived")
	}
}

func TestIndexerFieldChanged(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, values(0, 3)...)
	s := open(t, t.TempDir())
	ix, stop := startIndexer(t, s, b, "id")
	eventually(t, "index", caughtUp(ix, 3))
	stop()
	ix, _ = startIndexer(t, s, b, "alt")
	eventually(t, "reindex", func() bool { return caughtUp(ix, 3)() && len(lookup(t, s, "t", "alt-1")) == 1 })
	if len(lookup(t, s, "t", "id-1")) != 0 {
		t.Fatal("old field entries survived")
	}
}

func TestIndexerNewPartitions(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	s := open(t, t.TempDir())
	ix, _ := startIndexer(t, s, b, "id")
	eventually(t, "empty", caughtUp(ix, 0))
	if _, err := admin(t, b).CreatePartitions(context.Background(), 1, "t"); err != nil {
		t.Fatal(err)
	}
	kafkatest.Produce(t, b, "t", 1, values(0, 4)...)
	eventually(t, "new partition", caughtUp(ix, 4))
}

func TestIndexerReportsError(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "other")
	ix, _ := startIndexer(t, open(t, t.TempDir()), b, "id")
	eventually(t, "error", func() bool { return ix.Status().Error != "" })
}
