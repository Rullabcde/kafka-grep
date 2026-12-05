package server

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"kafkagrep/internal/config"
	"kafkagrep/internal/index"
	"kafkagrep/internal/kafkatest"
)

func get(t *testing.T, cfg config.Config, path string) (int, string, string) {
	t.Helper()
	return getWith(t, cfg, nil, nil, path)
}

func getWith(t *testing.T, cfg config.Config, store *index.Store, indexers []*index.Indexer, path string) (int, string, string) {
	t.Helper()
	h, err := New(cfg, store, indexers)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(h)
	defer s.Close()
	resp, err := s.Client().Get(s.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header.Get("Content-Type"), string(b)
}

func TestSSESearch(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "news")
	kafkatest.Produce(t, b, "news", 0, `{"id":"a1"}`, `{"id":"a2"}`)
	_, _, body := get(t, config.Config{Brokers: b}, "/api/search?topics=news&q=a2")
	if !strings.Contains(body, "event: match") || !strings.Contains(body, `"offset":1`) || !strings.Contains(body, "event: done") {
		t.Fatalf("body = %s", body)
	}
}

func TestSSEBadInput(t *testing.T) {
	for _, path := range []string{"/api/search?topics=t&q=/(/", "/api/search?topics=t&since=zzz"} {
		_, _, body := get(t, config.Config{Brokers: []string{"127.0.0.1:1"}}, path)
		if !strings.Contains(body, "event: error") || !strings.Contains(body, `"kind":"filter"`) || strings.Contains(body, "event: done") {
			t.Errorf("%s: %s", path, body)
		}
	}
}

func TestClassifyError(t *testing.T) {
	cases := map[string]string{
		`topic "x" not found`:             "topic",
		"no topic matched the request":    "topic",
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

func TestSplitList(t *testing.T) {
	if got := splitList("a,b, c, ,d"); strings.Join(got, ",") != "a,b,c,d" {
		t.Fatalf("splitList got %v", got)
	}
}
