package main

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"kafkagrep/internal/kafkatest"
)

func parse(t *testing.T, args ...string) Command {
	t.Helper()
	c, err := parseArgs(args)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestParseArgsFlagsAnywhere(t *testing.T) {
	a := parse(t, "news-raw", "abc", "-s", "6h")
	b := parse(t, "-s", "6h", "news-raw", "abc")
	if !reflect.DeepEqual(a, b) || a.Topic != "news-raw" || a.Term != "abc" || a.Since != "6h" || a.Name != "search" {
		t.Fatalf("a=%+v b=%+v", a, b)
	}
}

func TestParseArgsDefaults(t *testing.T) {
	if c := parse(t, "t", "abc"); c.Limit != 1 || c.Field != "" || c.Text {
		t.Fatalf("lookup %+v", c)
	}
	if c := parse(t, "t", "abc", "-t"); c.Limit != 50 || !c.Text {
		t.Fatalf("scan %+v", c)
	}
	if c := parse(t, "t", "abc", "-n", "7", "-f", "data.id"); c.Limit != 7 || c.Field != "data.id" {
		t.Fatalf("explicit %+v", c)
	}
}

func TestParseArgsMissingTerm(t *testing.T) {
	for _, args := range [][]string{{"news-raw"}, {}, {"a", "b", "c"}} {
		if _, err := parseArgs(args); err == nil || !strings.Contains(err.Error(), "kg <topic>") {
			t.Errorf("%v: err = %v", args, err)
		}
	}
}

func TestParseArgsSubcommands(t *testing.T) {
	if c := parse(t, "serve", "--config", "x.json"); c.Name != "serve" || c.ConfigPath != "x.json" {
		t.Fatalf("%+v", c)
	}
	if c := parse(t, "status"); c.Name != "status" {
		t.Fatalf("%+v", c)
	}
}

func TestParseArgsDashDash(t *testing.T) {
	if c := parse(t, "--", "serve", "-weird-id"); c.Name != "search" || c.Topic != "serve" || c.Term != "-weird-id" {
		t.Fatalf("%+v", c)
	}
}

func TestParseArgsIgnoreCaseNeedsText(t *testing.T) {
	if _, err := parseArgs([]string{"t", "abc", "-i"}); err == nil {
		t.Fatal("-i without -t must be rejected, not ignored")
	}
}

func TestExitCode(t *testing.T) {
	cases := []struct {
		n    int
		err  error
		want int
	}{{1, nil, 0}, {0, nil, 1}, {1, errors.New("x"), 2}, {0, context.Canceled, 130}}
	for _, c := range cases {
		if got := exitCode(c.n, c.err); got != c.want {
			t.Errorf("exitCode(%d,%v)=%d want %d", c.n, c.err, got, c.want)
		}
	}
}

func kg(ctx context.Context, brokers []string, args ...string) (int, string, string) {
	var out, errOut bytes.Buffer
	getenv := func(k string) string {
		switch k {
		case "KG_BROKERS":
			return strings.Join(brokers, ",")
		case "KG_SERVER":
			return "http://127.0.0.1:1" // nothing listens here
		}
		return ""
	}
	code := run(ctx, args, getenv, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestRunDirectSearch(t *testing.T) {
	_, b := kafkatest.Cluster(t, 1, "news")
	kafkatest.Produce(t, b, "news", 0, `{"id":"a1","title":"hello"}`, `{"id":"a2","title":"world"}`)
	ctx := context.Background()

	code, out, _ := kg(ctx, b, "news", "a2")
	if code != 0 || !strings.Contains(out, `"offset":1`) || strings.Count(out, "\n") != 1 {
		t.Fatalf("id: code=%d out=%q", code, out)
	}
	code, out, _ = kg(ctx, b, "news", "hello", "-t")
	if code != 0 || !strings.Contains(out, `"offset":0`) {
		t.Fatalf("text: code=%d out=%q", code, out)
	}
	if code, out, _ = kg(ctx, b, "news", "zzz"); code != 1 || out != "" {
		t.Fatalf("missing: code=%d out=%q", code, out)
	}
	code, _, errOut := kg(ctx, b, "nope", "a1")
	if code != 2 || !strings.Contains(errOut, "nope") {
		t.Fatalf("unknown topic: code=%d err=%q", code, errOut)
	}
}

func TestRunInterrupted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	code, _, errOut := kg(ctx, []string{"127.0.0.1:1"}, "news", "a1")
	if code != 130 || !strings.Contains(errOut, "hasil sebagian") {
		t.Fatalf("code=%d err=%q", code, errOut)
	}
}

func TestPreviewStripsControlCharacters(t *testing.T) {
	if got := preview("a\x1b[2Jb\nc"); strings.ContainsAny(got, "\x1b\n") {
		t.Fatalf("preview = %q", got)
	}
}
