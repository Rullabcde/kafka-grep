package scan

import (
	"runtime"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestLookupFieldBigNumber(t *testing.T) {
	got, ok := LookupField([]byte(`{"id":9007199254740993}`), "id")
	if !ok || got != "9007199254740993" {
		t.Fatalf("got %q %v", got, ok)
	}
}

func TestLookupFieldNested(t *testing.T) {
	got, ok := LookupField([]byte(`{"data":{"article":{"id":"x1"}}}`), "data.article.id")
	if !ok || got != "x1" {
		t.Fatalf("got %q %v", got, ok)
	}
}

func TestLookupFieldRejects(t *testing.T) {
	for _, v := range []string{`not json`, ``, `{"a":1}`, `{"id":{"x":1}}`, `{"id":null}`, `{"id":true}`, `{"id":"a"} trailing`, `["id"]`} {
		if got, ok := LookupField([]byte(v), "id"); ok {
			t.Errorf("LookupField(%q) = %q, want rejected", v, got)
		}
	}
}

// backslash keeps \-escapes in test data from being decoded by editors.
var backslash = string(rune(92))

func idHit(m Matcher, value string) bool {
	_, _, ok := m.Match(nil, []byte(value), nil)
	return ok
}

func TestIDMatcherEscaped(t *testing.T) {
	cases := []struct{ id, value string }{
		{"a/b", `{"id":"a\/b"}`},
		{"éx", `{"id":"` + backslash + `u00e9x"}`},
		{`q"z`, `{"id":"q\"z"}`},
	}
	for _, c := range cases {
		if !idHit(NewIDMatcher("id", c.id), c.value) {
			t.Errorf("id %q not found in %s", c.id, c.value)
		}
	}
}

func TestIDMatcherNotSubstring(t *testing.T) {
	m := NewIDMatcher("id", "abc")
	if idHit(m, `{"id":"abcd"}`) || idHit(m, `{"ref":"abc"}`) {
		t.Fatal("matched something that is not id == abc")
	}
	field, target, ok := m.Match(nil, []byte(`{"id":"abc"}`), nil)
	if !ok || field != "id" || target != "abc" {
		t.Fatalf("Match = %q %q %v", field, target, ok)
	}
}

func query(t *testing.T, q string, ci bool) Matcher {
	t.Helper()
	m, err := NewQueryMatcher(q, ci)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func hit(m Matcher, key, value string, headers ...kgo.RecordHeader) bool {
	_, _, ok := m.Match([]byte(key), []byte(value), headers)
	return ok
}

func hdr(k, v string) kgo.RecordHeader { return kgo.RecordHeader{Key: k, Value: []byte(v)} }

func TestQueryMatcherSubstring(t *testing.T) {
	m := query(t, "payment", false)
	if !hit(m, "payment-1", `{}`) || !hit(m, "k", `{"e":"payment_x"}`) || !hit(m, "k", `{}`, hdr("origin", "payment_svc")) {
		t.Fatal("expected match on key, value and header")
	}
	if hit(m, "abc", `{"e":"refund"}`) || hit(m, "k", "PAYMENT") {
		t.Fatal("unexpected match")
	}
}

func TestQueryMatcherIgnoreCase(t *testing.T) {
	m := query(t, "PayMent.1", true)
	if !hit(m, "", "xx PAYMENT.1 yy") || hit(m, "", "payment-1") {
		t.Fatal("case-insensitive literal match is wrong")
	}
}

// Allocation is measured in bytes: copying the value to lower-case it would cost
// at least its length per record. (Counting allocations is unstable under -race,
// which makes sync.Pool drop items.)
func TestQueryMatcherIgnoreCaseAllocs(t *testing.T) {
	m := query(t, "needle", true)
	value := []byte(strings.Repeat("HAYSTACK ", 4000))
	const runs = 200
	var before, after runtime.MemStats
	m.Match(nil, value, nil)
	runtime.ReadMemStats(&before)
	for range runs {
		m.Match(nil, value, nil)
	}
	runtime.ReadMemStats(&after)
	if per := (after.TotalAlloc - before.TotalAlloc) / runs; per > uint64(len(value))/2 {
		t.Fatalf("allocated %d bytes per %d byte record", per, len(value))
	}
}

func TestQueryMatcherRegex(t *testing.T) {
	m := query(t, `/order-\d+/`, false)
	if !hit(m, "", `{"o":"order-42"}`) || hit(m, "", `{"o":"abc"}`) {
		t.Fatal("regex")
	}
}

func TestQueryMatcherBadRegex(t *testing.T) {
	if _, err := NewQueryMatcher("/(/", false); err == nil {
		t.Fatal("want error")
	}
}

func TestQueryMatcherExpr(t *testing.T) {
	m := query(t, `value.userId == "123"`, false)
	field, target, ok := m.Match(nil, []byte(`{"userId":"123"}`), nil)
	if !ok || field != "userId" || target != "123" {
		t.Fatalf("Match = %q %q %v", field, target, ok)
	}
	if hit(m, "", `{"userId":"456"}`) {
		t.Fatal("unexpected")
	}
	if !hit(query(t, `headers.source contains "pay"`, false), "", "", hdr("source", "payment")) {
		t.Fatal("header contains")
	}
	if !hit(query(t, `key == "k1"`, false), "k1", "") {
		t.Fatal("key equality")
	}
}

// A != expression must not be dropped just because the target is absent from the bytes.
func TestQueryMatcherNotEqual(t *testing.T) {
	if !hit(query(t, `value.status != "PAID"`, false), "", `{"status":"FAILED"}`) {
		t.Fatal("!= did not match a different value")
	}
}

func TestQueryMatcherPlainTextWithOperatorWord(t *testing.T) {
	if !hit(query(t, "response contains error", false), "", "the response contains error here") {
		t.Fatal("free text containing the word 'contains' must be a substring search")
	}
}

func TestQueryMatcherEmpty(t *testing.T) {
	if !hit(query(t, "", false), "", "anything") {
		t.Fatal("empty matches all")
	}
}
