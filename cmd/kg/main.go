// Command kg searches Kafka messages by ID or text.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"kafkagrep/internal/config"
	"kafkagrep/internal/scan"
	"kafkagrep/internal/server"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	os.Exit(run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

// exitCode: 0 found, 1 not found, 2 error, 130 interrupted.
func exitCode(matches int, err error) int {
	switch {
	case errors.Is(err, context.Canceled):
		return 130
	case err != nil:
		return 2
	case matches == 0:
		return 1
	}
	return 0
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	cmd, err := parseArgs(args)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	path := cmd.ConfigPath
	if path == "" {
		path = config.DefaultPath(getenv)
	} else if _, err := os.Stat(path); err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 2
	}
	cfg, err := config.Load(path, getenv)
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 2
	}
	switch cmd.Name {
	case "serve":
		if err := serve(ctx, cfg, stderr); err != nil {
			fmt.Fprintln(stderr, "error:", err)
			return 2
		}
		return 0
	case "status":
		fmt.Fprintln(stderr, "error: status belum tersedia")
		return 2
	}
	return search(ctx, cfg, cmd, stdout, stderr)
}

func serve(ctx context.Context, cfg config.Config, stderr io.Writer) error {
	h, err := server.New(cfg)
	if err != nil {
		return err
	}
	srv := &http.Server{Addr: cfg.Listen, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	fmt.Fprintf(stderr, "web UI: http://%s\n", cfg.Listen)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// topicSelector splits the topic argument into a name list or a regex.
func topicSelector(arg string) (names []string, pattern string) {
	if len(arg) > 2 && strings.HasPrefix(arg, "/") && strings.HasSuffix(arg, "/") {
		return nil, arg[1 : len(arg)-1]
	}
	for _, s := range strings.Split(arg, ",") {
		if s = strings.TrimSpace(s); s != "" {
			names = append(names, s)
		}
	}
	return names, ""
}

func search(ctx context.Context, cfg config.Config, cmd Command, stdout, stderr io.Writer) int {
	names, pattern := topicSelector(cmd.Topic)
	since, err := scan.ParseSince(cmd.Since)
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 2
	}
	var matcher scan.Matcher
	if cmd.Text {
		if matcher, err = scan.NewQueryMatcher(cmd.Term, cmd.IgnoreCase); err != nil {
			fmt.Fprintln(stderr, "error:", err)
			return 2
		}
	} else {
		field := cmd.Field
		if field == "" {
			field = cfg.Field(cmd.Topic)
		}
		matcher = scan.NewIDMatcher(field, cmd.Term)
	}

	progress := scan.NewProgress()
	if isTerminal(stderr) {
		defer showProgress(stderr, progress)()
	}
	out := newPrinter(stdout, cmd.JSON, cmd.Limit)
	start := time.Now()
	res, err := scan.Run(ctx, scan.Options{
		Brokers: cfg.Brokers, Topics: names, Regex: pattern, Since: since,
		FromOffset: cmd.FromOffset, Limit: cmd.Limit, Matcher: matcher, Progress: progress,
	}, out.print)

	switch {
	case errors.Is(err, context.Canceled):
		fmt.Fprintln(stderr, "dihentikan: hasil sebagian")
	case err != nil:
		fmt.Fprintln(stderr, "error:", err)
	}
	fmt.Fprintf(stderr, "%d hasil · %d pesan dibaca (%s) · %s\n",
		res.Matches, res.Scanned, size(res.Bytes), time.Since(start).Round(time.Millisecond))
	return exitCode(res.Matches, err)
}

func size(b int64) string {
	switch {
	case b >= 1e9:
		return fmt.Sprintf("%.1f GB", float64(b)/1e9)
	case b >= 1e6:
		return fmt.Sprintf("%.1f MB", float64(b)/1e6)
	}
	return fmt.Sprintf("%.1f kB", float64(b)/1e3)
}

// showProgress redraws one status line until the returned stop is called.
func showProgress(w io.Writer, p *scan.Progress) (stop func()) {
	done, stopped := make(chan struct{}), make(chan struct{})
	start := time.Now()
	go func() {
		defer close(stopped)
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				s := p.Snapshot()
				if s.Total > 0 {
					fmt.Fprintf(w, "\r\033[K%d%% · %s · %s/s", 100*s.Scanned/s.Total, size(s.Bytes),
						size(int64(float64(s.Bytes)/time.Since(start).Seconds())))
				}
			}
		}
	}()
	return func() { close(done); <-stopped; fmt.Fprint(w, "\r\033[K") }
}
