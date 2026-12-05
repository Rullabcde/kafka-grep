package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"kafkagrep/internal/scan"
)

const defaultWebLimit = 100

// search handles GET /api/search and streams matches as server-sent events.
func (s *Server) search(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	out := &sseWriter{w: w, f: flusher}
	fail := func(err error) {
		kind, msg := classifyError(err)
		out.write("error", errorEvent{Kind: kind, Message: msg})
	}

	since, err := scan.ParseSince(q.Get("since"))
	if err != nil {
		fail(err)
		return
	}
	matcher, err := scan.NewQueryMatcher(q.Get("q"), q.Get("ci") == "true" || q.Get("ci") == "1")
	if err != nil {
		fail(err)
		return
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = defaultWebLimit
	}
	from, _ := strconv.ParseInt(q.Get("from"), 10, 64)
	progress := scan.NewProgress()
	start := time.Now()

	done := make(chan struct{})
	var ticker sync.WaitGroup
	ticker.Go(func() {
		t := time.NewTicker(250 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				out.write("progress", progressAt(progress, time.Since(start)))
			}
		}
	})
	res, err := scan.Run(r.Context(), scan.Options{
		Brokers: s.cfg.Brokers, Topics: splitList(q.Get("topics")), Regex: q.Get("regex"),
		Since: since, FromOffset: from, Limit: limit, Matcher: matcher, Progress: progress,
	}, func(m scan.Match) { out.write("match", m) })
	close(done)
	ticker.Wait() // nothing may write to w after the handler returns

	switch {
	case errors.Is(err, context.Canceled):
	case err != nil:
		fail(err)
	default:
		out.write("done", doneEvent{
			Matches: res.Matches, Scanned: res.Scanned, Bytes: res.Bytes,
			ElapsedMS: time.Since(start).Milliseconds(), Source: "scan",
		})
	}
}

type progressEvent struct {
	scan.ProgressSnapshot
	RateBPS int64 `json:"rate_bps"`
	ETAMS   int64 `json:"eta_ms"`
}

func progressAt(p *scan.Progress, elapsed time.Duration) progressEvent {
	e := progressEvent{ProgressSnapshot: p.Snapshot()}
	if secs := elapsed.Seconds(); secs > 0 {
		e.RateBPS = int64(float64(e.Bytes) / secs)
	}
	if e.Scanned > 0 && e.Total > e.Scanned {
		e.ETAMS = int64(float64(elapsed.Milliseconds()) * float64(e.Total-e.Scanned) / float64(e.Scanned))
	}
	return e
}

type errorEvent struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
}

type doneEvent struct {
	Matches   int    `json:"matches"`
	Scanned   int64  `json:"scanned"`
	Bytes     int64  `json:"bytes"`
	ElapsedMS int64  `json:"elapsed_ms"`
	Source    string `json:"source"`
}

type sseWriter struct {
	mu sync.Mutex
	w  http.ResponseWriter
	f  http.Flusher
}

func (s *sseWriter) write(name string, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", name, b)
	s.f.Flush()
}

// classifyError maps a scan error to a UI-facing kind and raw message.
func classifyError(err error) (kind, message string) {
	if err == nil {
		return "internal", ""
	}
	s := err.Error()
	lower := strings.ToLower(s)
	has := func(words ...string) bool {
		for _, w := range words {
			if strings.Contains(lower, w) {
				return true
			}
		}
		return false
	}
	switch {
	case has("filter is not valid"):
		return "filter", s
	case has("not found", "no topic"):
		return "topic", s
	case has("dial", "connect", "refused", "broker", "timeout", "deadline", "eof"):
		return "broker", s
	case has("filter", "regexp"):
		return "filter", s
	default:
		return "internal", s
	}
}

func UIHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(indexHTML))
	})
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
