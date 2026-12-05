package scan

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
)

// decodeJSON parses one complete JSON document, keeping numbers exact.
func decodeJSON(data []byte) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, false
	}
	return v, true
}

func walk(v any, path string) (any, bool) {
	for _, p := range strings.Split(path, ".") {
		m, ok := v.(map[string]any)
		if !ok {
			return nil, false
		}
		if v, ok = m[p]; !ok {
			return nil, false
		}
	}
	return v, true
}

// LookupField returns the string or number at a dotted path in a JSON value.
func LookupField(value []byte, path string) (string, bool) {
	doc, ok := decodeJSON(value)
	if !ok {
		return "", false
	}
	v, ok := walk(doc, path)
	if !ok {
		return "", false
	}
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	default:
		return "", false
	}
}

// ruledOut reports that no string in value can decode to the plain needle: its
// bytes are absent and value has no \u escape that could spell them.
func ruledOut(value, needle []byte) bool {
	return !bytes.Contains(value, needle) && !bytes.Contains(value, unicodeEscape)
}

var unicodeEscape = []byte(`\u`)

// plain reports whether s needs no escaping in JSON, so that ruledOut applies.
func plain(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '_', c == '.', c == ':', c == '-':
		default:
			return false
		}
	}
	return s != ""
}
