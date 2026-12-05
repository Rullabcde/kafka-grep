package index

import (
	"context"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"kafkagrep/internal/kafkatest"
)

func TestIndexerSkipsAbortedRecords(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	ctx := context.Background()
	cl, err := kgo.NewClient(kgo.SeedBrokers(b...), kgo.TransactionalID("x"), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for _, step := range []struct {
		value string
		end   kgo.TransactionEndTry
	}{{`{"id":"good"}`, kgo.TryCommit}, {`{"id":"rolled-back"}`, kgo.TryAbort}} {
		if err := cl.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		if err := cl.ProduceSync(ctx, kgo.StringRecord(step.value)).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if err := cl.EndTransaction(ctx, step.end); err != nil {
			t.Fatal(err)
		}
	}
	s := open(t, t.TempDir())
	ix, _ := startIndexer(t, s, b, "id")
	eventually(t, "index", caughtUp(ix, 1))
	if len(lookup(t, s, "t", "rolled-back")) != 0 || len(lookup(t, s, "t", "good")) != 1 {
		t.Fatal("aborted record was indexed")
	}
}

func TestLookupEscapedIDKeepsEntry(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, `{"id":"`+string(rune(92))+`u0061bc"}`)
	s := open(t, t.TempDir())
	indexValues(t, s, b, 0)
	if err := s.Put("t", 0, 1, []Entry{at("abc", 0, 0, 1)}, 0); err != nil {
		t.Fatal(err)
	}
	if res := doLookup(t, s, b, "abc"); len(res.Matches) != 1 || len(lookup(t, s, "t", "abc")) != 1 {
		t.Fatalf("%+v", res)
	}
}

// IDs too long to index must still be found.
func TestLookupLongID(t *testing.T) {
	long := strings.Repeat("a", maxIDBytes+1)
	_, b := kafkatest.Cluster(t, 1, "t")
	kafkatest.Produce(t, b, "t", 0, `{"id":"`+long+`"}`)
	s := open(t, t.TempDir())
	indexValues(t, s, b, 0)
	if err := s.Put("t", 0, 1, nil, 1); err != nil {
		t.Fatal(err)
	}
	if res := doLookup(t, s, b, long); len(res.Matches) != 1 || res.Indexed {
		t.Fatalf("matches=%d indexed=%v", len(res.Matches), res.Indexed)
	}
}
