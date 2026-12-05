package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"kafkagrep/internal/config"
	"kafkagrep/internal/index"
	"kafkagrep/internal/scan"
	"kafkagrep/internal/server"
)

var errUnreachable = errors.New("server tidak terjangkau")

// getJSON asks kg serve. errUnreachable means no connection could be made.
func getJSON(ctx context.Context, cfg config.Config, path string, q url.Values, into any) error {
	u := strings.TrimRight(cfg.Server, "/") + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		var op *net.OpError
		if ctx.Err() == nil && errors.As(err, &op) && op.Op == "dial" {
			return fmt.Errorf("%w: %s", errUnreachable, cfg.Server)
		}
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var e struct{ Message string }
		if json.Unmarshal(body, &e) != nil || e.Message == "" {
			e.Message = strings.TrimSpace(string(body))
		}
		return fmt.Errorf("server %s: %s", resp.Status, e.Message)
	}
	return json.NewDecoder(resp.Body).Decode(into)
}

// lookupIDs finds an ID in each topic, through the server when it is up.
func lookupIDs(ctx context.Context, cfg config.Config, cmd Command, topics []string, stdout, stderr io.Writer) int {
	since, err := scan.ParseSince(cmd.Since)
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 2
	}
	start := time.Now()
	direct := false
	var matches []scan.Match
	var notes []string
	for _, topic := range topics {
		field := cmd.Field
		if field == "" {
			field = cfg.Field(topic)
		}
		var res index.LookupResult
		if !direct {
			q := url.Values{"topic": {topic}, "id": {cmd.Term}, "limit": {strconv.Itoa(cmd.Limit)}}
			// Without -f the server's own config decides the field.
			if cmd.Field != "" {
				q.Set("field", cmd.Field)
			}
			if cmd.Since != "" {
				q.Set("since", cmd.Since)
			}
			if cmd.FromOffset > 0 {
				q.Set("from", strconv.FormatInt(cmd.FromOffset, 10))
			}
			err = getJSON(ctx, cfg, "/api/lookup", q, &res)
			if errors.Is(err, errUnreachable) {
				fmt.Fprintln(stderr, "server tidak terjangkau, scan langsung")
				direct = true
			} else if err == nil && !res.Indexed {
				notes = append(notes, fmt.Sprintf("topic %s belum ter-index; tambahkan ke \"index\" di config kg serve", topic))
			}
		}
		if direct {
			progress := scan.NewProgress()
			stop := func() {}
			if isTerminal(stderr) {
				stop = showProgress(stderr, progress)
			}
			res, err = index.Lookup(ctx, nil, cfg.Brokers, index.LookupRequest{
				Topic: topic, Field: field, ID: cmd.Term, Limit: cmd.Limit,
				Since: since, FromOffset: cmd.FromOffset, Progress: progress,
			})
			stop()
		}
		matches = append(matches, res.Matches...)
		if err != nil {
			break
		}
		notes = append(notes, summary(topic, res))
	}

	scan.SortNewestFirst(matches)
	if cmd.Limit > 0 && len(matches) > cmd.Limit {
		matches = matches[:cmd.Limit]
	}
	out := newPrinter(stdout, cmd.JSON, cmd.Limit)
	for _, m := range matches {
		out.print(m)
	}
	switch {
	case errors.Is(err, context.Canceled):
		fmt.Fprintln(stderr, "dihentikan: hasil sebagian")
	case err != nil:
		fmt.Fprintln(stderr, "error:", err)
	}
	for _, n := range notes {
		fmt.Fprintln(stderr, n)
	}
	fmt.Fprintf(stderr, "%d hasil · %s\n", len(matches), time.Since(start).Round(time.Millisecond))
	return exitCode(len(matches), err)
}

// summary says where an answer came from and what was actually read.
func summary(topic string, r index.LookupResult) string {
	checked := "hanya index"
	if len(r.Checked) > 0 {
		var parts []string
		for i, c := range r.Checked {
			if i == 4 {
				parts = append(parts, fmt.Sprintf("+%d partition", len(r.Checked)-i))
				break
			}
			parts = append(parts, fmt.Sprintf("p%d %d-%d", c.Partition, c.Start, c.End))
		}
		checked = strings.Join(parts, ", ")
	}
	s := fmt.Sprintf("%s · sumber: %s · dicek: %s", topic, r.Source, checked)
	if r.MayHaveNewer {
		s += "\nindex masih backfill: mungkin ada versi yang lebih baru"
	}
	return s
}

func status(ctx context.Context, cfg config.Config, stdout, stderr io.Writer) int {
	var topics []server.TopicInfo
	if err := getJSON(ctx, cfg, "/api/topics", nil, &topics); err != nil {
		fmt.Fprintf(stderr, "error: %v (jalankan: kg serve)\n", err)
		return exitCode(0, err)
	}
	w := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "TOPIC\tFIELD\tSELESAI\tTER-INDEX\tLAG\tDILEWATI\tUKURAN\tERROR")
	n := 0
	for _, t := range topics {
		if st := t.Index; st != nil {
			n++
			fmt.Fprintf(w, "%s\t%s\t%d%%\t%d\t%d\t%d\t%s\t%s\n", clean(st.Topic), clean(st.Field), int(st.Percent),
				st.Indexed, st.Lag, st.Skipped, size(st.SizeBytes), clean(st.Error))
		}
	}
	if n == 0 {
		fmt.Fprintln(stderr, "belum ada topic ter-index; tambahkan ke \"index\" di config")
		return 0
	}
	_ = w.Flush()
	return 0
}
