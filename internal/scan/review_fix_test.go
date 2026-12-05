package scan

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// txn produces values in one transaction and ends it as asked; a nil end leaves
// it open until the test finishes.
func txn(t *testing.T, brokers []string, id string, end *kgo.TransactionEndTry, values ...string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.TransactionalID(id), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx := context.Background()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	for _, v := range values {
		if err := cl.ProduceSync(ctx, kgo.StringRecord(v)).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	if end != nil {
		if err := cl.EndTransaction(ctx, *end); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRunSkipsUncommittedRecords(t *testing.T) {
	_, b := newCluster(t, 1, "t")
	commit, abort := kgo.TryCommit, kgo.TryAbort
	txn(t, b, "a", &abort, "aborted-1", "aborted-2")
	txn(t, b, "b", &commit, "good")
	txn(t, b, "c", &abort, "aborted-tail")
	txn(t, b, "d", nil, "still-open")
	for _, chunk := range []int64{1, 500} {
		got, _, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: matchAll{}, ChunkRecords: chunk, IdleTimeout: 3 * time.Second})
		var values []string
		for _, m := range got {
			values = append(values, m.Value)
		}
		if err != nil || strings.Join(values, ",") != "good" {
			t.Fatalf("chunk %d: got %v err %v", chunk, values, err)
		}
	}
}

// JSON may escape any character, including ones the raw-bytes prefilter expects.
func TestMatchersFindUnicodeEscapedASCII(t *testing.T) {
	value := `{"id":"` + backslash + `u0061bc"}`
	if !idHit(NewIDMatcher("id", "abc"), value) {
		t.Error("id matcher missed an escaped id")
	}
	if !hit(query(t, `value.id == "abc"`, false), "", value) {
		t.Error("expression missed an escaped value")
	}
}
