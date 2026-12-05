package scan

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Matcher decides whether a record matches. field and target name the JSON
// field that caused the match, when there is one. Implementations are safe for
// concurrent use.
type Matcher interface {
	Match(key, value []byte, headers []kgo.RecordHeader) (field, target string, ok bool)
}

type matchAll struct{}

func (matchAll) Match(_, _ []byte, _ []kgo.RecordHeader) (string, string, bool) { return "", "", true }

type idMatcher struct {
	field, id string
	needle    []byte // nil when the id may be escaped in JSON
}

// NewIDMatcher matches records whose JSON value has field exactly equal to id.
func NewIDMatcher(field, id string) Matcher {
	m := &idMatcher{field: field, id: id}
	if plain(id) {
		m.needle = []byte(id)
	}
	return m
}

func (m *idMatcher) Match(_, value []byte, _ []kgo.RecordHeader) (string, string, bool) {
	if m.needle != nil && !bytes.Contains(value, m.needle) {
		return "", "", false
	}
	if got, ok := LookupField(value, m.field); ok && got == m.id {
		return m.field, m.id, true
	}
	return "", "", false
}

type textMatcher struct {
	substr []byte
	re     *regexp.Regexp
}

func (m *textMatcher) test(b []byte) bool {
	if m.re != nil {
		return m.re.Match(b)
	}
	return bytes.Contains(b, m.substr)
}

func (m *textMatcher) Match(key, value []byte, headers []kgo.RecordHeader) (string, string, bool) {
	if m.test(key) || m.test(value) {
		return "", "", true
	}
	for _, h := range headers {
		if m.test([]byte(h.Key)) || m.test(h.Value) {
			return "", "", true
		}
	}
	return "", "", false
}

// NewQueryMatcher understands a substring, /regex/, or an expression such as
// value.userId == "1", key != "k" or headers.source contains "pay".
func NewQueryMatcher(query string, caseInsensitive bool) (Matcher, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return matchAll{}, nil
	}
	if len(q) > 2 && strings.HasPrefix(q, "/") && strings.HasSuffix(q, "/") {
		pattern := q[1 : len(q)-1]
		if caseInsensitive {
			pattern = "(?i)" + pattern
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, fmt.Errorf("filter is not valid: %w", err)
		}
		return &textMatcher{re: re}, nil
	}
	if e, ok := parseExpr(q); ok {
		return e, nil
	}
	if caseInsensitive {
		// A compiled literal folds case without copying every record.
		return &textMatcher{re: regexp.MustCompile("(?i)" + regexp.QuoteMeta(q))}, nil
	}
	return &textMatcher{substr: []byte(q)}, nil
}
