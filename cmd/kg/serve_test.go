package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"kafkagrep/internal/config"
	"kafkagrep/internal/kafkatest"
	"kafkagrep/internal/server"
)

func kgEnv(ctx context.Context, env map[string]string, args ...string) (int, string, string) {
	var out, errOut bytes.Buffer
	code := run(ctx, args, func(k string) string { return env[k] }, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestRunViaServer(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "news")
	kafkatest.Produce(t, b, "news", 0, `{"id":"a1"}`)
	h, err := server.New(config.Config{Brokers: b}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(h)
	defer s.Close()
	// The CLI's own brokers are unreachable: the answer must come from the server.
	env := map[string]string{"KG_SERVER": s.URL, "KG_BROKERS": "127.0.0.1:1"}
	code, out, errOut := kgEnv(context.Background(), env, "news", "a1")
	if code != 0 || !strings.Contains(out, `"offset":0`) || !strings.Contains(errOut, "sumber: scan") || !strings.Contains(errOut, "belum ter-index") {
		t.Fatalf("code=%d out=%q err=%q", code, out, errOut)
	}
	if code, _, errOut = kgEnv(context.Background(), env, "zzz", "a1"); code != 2 || !strings.Contains(errOut, "zzz") {
		t.Fatalf("code=%d err=%q", code, errOut)
	}
}

func TestRunServerFailureDoesNotFallBack(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer s.Close()
	code, _, errOut := kgEnv(context.Background(), map[string]string{"KG_SERVER": s.URL}, "news", "a1")
	if code != 2 || !strings.Contains(errOut, "boom") || strings.Contains(errOut, "scan langsung") {
		t.Fatalf("code=%d err=%q", code, errOut)
	}
}

func TestRunUnreachableServerScansDirectly(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "news")
	kafkatest.Produce(t, b, "news", 0, `{"id":"a1"}`)
	code, out, errOut := kgEnv(context.Background(), map[string]string{"KG_SERVER": "http://127.0.0.1:1", "KG_BROKERS": b[0]}, "news", "a1")
	if code != 0 || !strings.Contains(out, "a1") || !strings.Contains(errOut, "server tidak terjangkau, scan langsung") {
		t.Fatalf("code=%d out=%q err=%q", code, out, errOut)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func TestServeIndexesAndReportsStatus(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "news")
	kafkatest.Produce(t, b, "news", 0, `{"id":"a1"}`, `{"id":"a2"}`)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	cfg := `{"data_dir":"` + dir + `","index":[{"topic":"news"}]}`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"KG_BROKERS": b[0], "KG_LISTEN": addr, "KG_SERVER": "http://" + addr}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	var log syncBuffer
	go func() {
		done <- run(ctx, []string{"serve", "--config", cfgPath}, func(k string) string { return env[k] }, &log, &log)
	}()
	defer cancel()

	var out, errOut string
	var code int
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		code, out, errOut = kgEnv(context.Background(), env, "--config", cfgPath, "news", "a2")
		if strings.Contains(errOut, "sumber: index ") {
			break
		}
	}
	if code != 0 || !strings.Contains(out, `"offset":1`) || !strings.Contains(errOut, "sumber: index ") {
		t.Fatalf("code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = kgEnv(context.Background(), env, "--config", cfgPath, "status")
	if code != 0 || !strings.Contains(out, "news") || !strings.Contains(out, "100%") {
		t.Fatalf("status code=%d out=%q err=%q", code, out, errOut)
	}
	cancel()
	select {
	case code = <-done:
		if code != 0 {
			t.Fatalf("serve exit %d: %s", code, log.b.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not shut down")
	}
}

func TestStatusServerDown(t *testing.T) {
	code, _, errOut := kgEnv(context.Background(), map[string]string{"KG_SERVER": "http://127.0.0.1:1"}, "status")
	if code != 2 || !strings.Contains(errOut, "kg serve") {
		t.Fatalf("code=%d err=%q", code, errOut)
	}
}
