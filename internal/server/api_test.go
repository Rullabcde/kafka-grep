package server

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	"kafkagrep/internal/config"
	"kafkagrep/internal/index"
	"kafkagrep/internal/kafkatest"
)

func TestAPILookup(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "news")
	kafkatest.Produce(t, b, "news", 0, `{"data":{"k":"a1"}}`, `{"data":{"k":"a2"}}`)
	cfg := config.Config{Brokers: b, Index: []config.IndexTopic{{Topic: "news", Field: "data.k"}}}
	code, ctype, body := get(t, cfg, "/api/lookup?topic=news&id=a2")
	var res index.LookupResult
	if err := json.Unmarshal([]byte(body), &res); err != nil || code != 200 || !strings.HasPrefix(ctype, "application/json") {
		t.Fatalf("%d %s %s", code, ctype, body)
	}
	if len(res.Matches) != 1 || res.Matches[0].Offset != 1 || !strings.Contains(body, `"may_have_newer":false`) {
		t.Fatalf("%s", body)
	}
	if code, _, body = get(t, cfg, "/api/lookup?topic=zzz&id=a"); code != 404 || !strings.Contains(body, `"kind":"topic"`) {
		t.Fatalf("%d %s", code, body)
	}
	if code, _, body = get(t, cfg, "/api/lookup?topic=news"); code != 400 {
		t.Fatalf("%d %s", code, body)
	}
}

func TestAPITopics(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "news")
	store, err := index.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := config.Config{Brokers: b, Index: []config.IndexTopic{{Topic: "news", Field: "id"}, {Topic: "gone", Field: "id"}}}
	ix := []*index.Indexer{
		index.NewIndexer(store, b, cfg.Index[0]),
		index.NewIndexer(store, b, cfg.Index[1]),
	}
	var got []TopicInfo
	_, _, body := getWith(t, cfg, store, ix, "/api/topics")
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("%v %s", err, body)
	}
	if len(got) != 2 || got[0].Name != "gone" || got[0].Index == nil || got[1].Name != "news" || got[1].Index == nil {
		t.Fatalf("%s", body)
	}
	// Configured topics are still reported when the broker is down.
	cfg.Brokers = []string{"127.0.0.1:1"}
	ctxCode, _, body := getWith(t, cfg, store, ix, "/api/topics")
	if ctxCode != 200 || !strings.Contains(body, `"news"`) {
		t.Fatalf("%d %s", ctxCode, body)
	}
}

func TestSSELookup(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "news")
	kafkatest.Produce(t, b, "news", 0, `{"id":"a1"}`, `{"id":"a2"}`)
	_, _, body := get(t, config.Config{Brokers: b}, "/api/search?topics=news&id=a1")
	for _, want := range []string{"event: match", `"offset":0`, "event: done", `"source":"scan"`, `"indexed":false`, `"checked":[`} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %s in %s", want, body)
		}
	}
}

func TestSSEError(t *testing.T) {
	c, b := kafkatest.Cluster(t, 1, "news")
	kafkatest.Produce(t, b, "news", 0, `{"id":"a1"}`)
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
	for _, path := range []string{"/api/search?topics=news&q=a1", "/api/search?topics=news&id=a1"} {
		_, _, body := get(t, config.Config{Brokers: b}, path)
		if !strings.Contains(body, "event: error") || strings.Contains(body, "event: done") {
			t.Errorf("%s: %s", path, body)
		}
	}
}
