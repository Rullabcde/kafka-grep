package scan

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

type expr struct {
	field, op, target string
}

// parseExpr accepts field/op/target where field names a part of a record.
// Anything else is free text.
func parseExpr(q string) (*expr, bool) {
	at, op := -1, ""
	for _, candidate := range []string{"==", "!=", " contains "} {
		if i := strings.Index(q, candidate); i >= 0 && (at < 0 || i < at) {
			at, op = i, candidate
		}
	}
	if at < 0 {
		return nil, false
	}
	field := strings.TrimSpace(q[:at])
	known := field == "key" || field == "value" ||
		strings.HasPrefix(field, "value.") || strings.HasPrefix(field, "headers.")
	if !known || strings.ContainsAny(field, " \t") {
		return nil, false
	}
	target := strings.Trim(strings.TrimSpace(q[at+len(op):]), "\"'")
	return &expr{field: field, op: strings.TrimSpace(op), target: target}, true
}

func (e *expr) Match(key, value []byte, headers []kgo.RecordHeader) (string, string, bool) {
	var got string
	path, isPath := strings.CutPrefix(e.field, "value.")
	switch {
	case e.field == "key":
		got = string(key)
	case e.field == "value":
		got = string(value)
	case isPath:
		// Skip parsing when the target cannot be in this payload. Not valid
		// for !=, or for targets that JSON may escape.
		if e.op != "!=" && plain(e.target) && !bytes.Contains(value, []byte(e.target)) {
			return "", "", false
		}
		got = extractJSON(value, path)
	default:
		name := strings.TrimPrefix(e.field, "headers.")
		for _, h := range headers {
			if h.Key == name {
				got = string(h.Value)
			}
		}
	}
	var ok bool
	switch e.op {
	case "==":
		ok = got == e.target
	case "!=":
		ok = got != e.target
	case "contains":
		ok = strings.Contains(got, e.target)
	}
	if !ok || !isPath {
		return "", "", ok
	}
	return path, e.target, true
}

// extractJSON renders the value at a dotted path as text, "" when absent.
func extractJSON(data []byte, path string) string {
	doc, ok := decodeJSON(data)
	if !ok {
		return ""
	}
	v, ok := walk(doc, path)
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}
