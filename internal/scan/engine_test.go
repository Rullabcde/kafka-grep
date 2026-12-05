package scan

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func newCluster(t *testing.T, partitions int32, topic string) (*kfake.Cluster, []string) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(partitions, topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, c.ListenAddrs()
}

// produce writes value(i) for i in [0,n) to partition i%partitions.
func produce(t *testing.T, brokers []string, topic string, partitions, n int, value func(int) string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	base := time.Now().Add(-time.Hour)
	for i := 0; i < n; i++ {
		cl.Produce(context.Background(), &kgo.Record{
			Topic: topic, Partition: int32(i % partitions), Value: []byte(value(i)),
			Timestamp: base.Add(time.Duration(i) * time.Millisecond),
		}, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Error(err)
			}
		})
	}
	if err := cl.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func plainValue(i int) string { return fmt.Sprintf(`{"id":"id-%d"}`, i) }

func run(t *testing.T, o Options) ([]Match, Result, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var got []Match
	res, err := Run(ctx, o, func(m Match) { got = append(got, m) })
	return got, res, err
}

func TestRunFindsAllAcrossPartitions(t *testing.T) {
	_, b := newCluster(t, 4, "t")
	produce(t, b, "t", 4, 20000, func(i int) string {
		if i%5000 == 1234 {
			return `{"v":"NEEDLE"}`
		}
		return plainValue(i)
	})
	got, res, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: query(t, "NEEDLE", false), ChunkRecords: 500})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 || res.Matches != 4 || res.Scanned != 20000 {
		t.Fatalf("matches=%d res=%+v", len(got), res)
	}
}

func TestRunNewestFirstStopsEarly(t *testing.T) {
	_, b := newCluster(t, 1, "t")
	produce(t, b, "t", 1, 5000, plainValue)
	got, res, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: NewIDMatcher("id", "id-4999"), Limit: 1, ChunkRecords: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Offset != 4999 || res.Scanned > 400 {
		t.Fatalf("got=%+v scanned=%d", got, res.Scanned)
	}
	if len(res.Checked) != 1 || res.Checked[0].Start != 4900 || res.Checked[0].End != 5000 {
		t.Fatalf("checked = %+v", res.Checked)
	}
}

func TestRunLimitKeepsNewest(t *testing.T) {
	_, b := newCluster(t, 1, "t")
	produce(t, b, "t", 1, 1000, func(i int) string {
		if i%200 == 0 {
			return "HIT"
		}
		return "x"
	})
	got, _, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: query(t, "HIT", false), Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Offset != 800 || got[1].Offset != 600 {
		t.Fatalf("got %+v", got)
	}
}

func TestRunSinceAndFromOffset(t *testing.T) {
	_, b := newCluster(t, 1, "t")
	produce(t, b, "t", 1, 100, plainValue)
	_, res, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: matchAll{}, FromOffset: 90})
	if err != nil || res.Scanned != 10 {
		t.Fatalf("from offset: scanned=%d err=%v", res.Scanned, err)
	}
	_, res, err = run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: matchAll{}, Since: time.Now()})
	if err != nil || res.Scanned != 0 {
		t.Fatalf("since now: scanned=%d err=%v", res.Scanned, err)
	}
}

func TestRunFetchError(t *testing.T) {
	c, b := newCluster(t, 1, "t")
	produce(t, b, "t", 1, 10, plainValue)
	c.ControlKey(int16(kmsg.Fetch), func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := r.(*kmsg.FetchRequest)
		resp := req.ResponseKind().(*kmsg.FetchResponse)
		for _, rt := range req.Topics {
			st := kmsg.NewFetchResponseTopic()
			st.Topic, st.TopicID = rt.Topic, rt.TopicID
			for _, rp := range rt.Partitions {
				sp := kmsg.NewFetchResponseTopicPartition()
				sp.Partition, sp.ErrorCode = rp.Partition, kerr.TopicAuthorizationFailed.Code
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	_, _, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: matchAll{}, IdleTimeout: 5 * time.Second})
	if err == nil || errors.Is(err, ErrStalled) {
		t.Fatalf("err = %v, want the fetch error", err)
	}
}

func TestRunStalled(t *testing.T) {
	_, b := newCluster(t, 1, "t")
	produce(t, b, "t", 1, 10, plainValue)
	_, _, err := run(t, Options{Brokers: b, Ranges: []Range{{Topic: "t", End: 1000}}, Matcher: matchAll{}, IdleTimeout: 500 * time.Millisecond})
	if !errors.Is(err, ErrStalled) {
		t.Fatalf("err = %v", err)
	}
}

func TestRunTransactionalTail(t *testing.T) {
	_, b := newCluster(t, 1, "t")
	cl, err := kgo.NewClient(kgo.SeedBrokers(b...), kgo.TransactionalID("tx"), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, kgo.StringRecord("a"), kgo.StringRecord("b")).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	got, res, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: matchAll{}, IdleTimeout: 3 * time.Second})
	if err != nil || len(got) != 2 || res.Scanned != 2 {
		t.Fatalf("got=%d res=%+v err=%v", len(got), res, err)
	}
}

func TestRunEmptyTopic(t *testing.T) {
	_, b := newCluster(t, 3, "t")
	start := time.Now()
	got, _, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: matchAll{}})
	if err != nil || len(got) != 0 || time.Since(start) > 2*time.Second {
		t.Fatalf("got=%d err=%v took=%v", len(got), err, time.Since(start))
	}
}

func TestRunUnknownTopic(t *testing.T) {
	_, b := newCluster(t, 1, "t")
	_, _, err := run(t, Options{Brokers: b, Topics: []string{"nope-topic"}, Matcher: matchAll{}})
	if err == nil || !strings.Contains(err.Error(), "nope-topic") {
		t.Fatalf("err = %v", err)
	}
}

func TestRunRegexTopics(t *testing.T) {
	_, b := newCluster(t, 1, "orders-a")
	produce(t, b, "orders-a", 1, 3, plainValue)
	got, _, err := run(t, Options{Brokers: b, Regex: "^orders-", Matcher: matchAll{}})
	if err != nil || len(got) != 3 {
		t.Fatalf("got=%d err=%v", len(got), err)
	}
	if _, _, err = run(t, Options{Brokers: b, Regex: "^zzz", Matcher: matchAll{}}); err == nil {
		t.Fatal("no matching topic must be an error")
	}
}

func TestRunCancel(t *testing.T) {
	_, b := newCluster(t, 1, "t")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Run(ctx, Options{Brokers: b, Topics: []string{"t"}, Matcher: matchAll{}}, func(Match) {})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestRunProgress(t *testing.T) {
	_, b := newCluster(t, 2, "t")
	produce(t, b, "t", 2, 100, plainValue)
	p := NewProgress()
	if _, _, err := run(t, Options{Brokers: b, Topics: []string{"t"}, Matcher: matchAll{}, Progress: p}); err != nil {
		t.Fatal(err)
	}
	s := p.Snapshot()
	if s.Scanned != 100 || s.Total != 100 || s.Bytes == 0 || len(s.Partitions) != 2 || !s.Partitions[0].Done {
		t.Fatalf("snapshot %+v", s)
	}
}

func TestParseSince(t *testing.T) {
	if got, err := ParseSince(""); err != nil || !got.IsZero() {
		t.Fatalf("empty: %v %v", got, err)
	}
	for _, in := range []string{"2026-01-02T03:04:05Z", "1767323045"} {
		if got, err := ParseSince(in); err != nil || got.UnixMilli() != 1767323045000 {
			t.Errorf("%s: %v %v", in, got, err)
		}
	}
	got, err := ParseSince("1d")
	if err != nil || time.Since(got) < 23*time.Hour || time.Since(got) > 25*time.Hour {
		t.Errorf("1d: %v %v", got, err)
	}
	for _, in := range []string{"12h", "30m"} {
		if got, err := ParseSince(in); err != nil || !got.Before(time.Now()) {
			t.Errorf("%s: %v %v", in, got, err)
		}
	}
	if _, err := ParseSince("not-a-time"); err == nil {
		t.Error("garbage must error")
	}
}

func TestDedupe(t *testing.T) {
	if got := strings.Join(dedupe([]string{"a", "b", "a", "c"}), ","); got != "a,b,c" {
		t.Fatalf("got %s", got)
	}
}
