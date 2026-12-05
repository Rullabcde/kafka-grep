package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
	"unicode"

	"kafkagrep/internal/scan"
)

func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

// clean replaces control characters so a record cannot drive the terminal.
func clean(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
}

func preview(v string) string {
	r := []rune(strings.Join(strings.Fields(clean(v)), " "))
	if len(r) > 100 {
		return string(r[:100]) + "…"
	}
	return string(r)
}

type printer struct {
	w            io.Writer
	table, whole bool
}

func newPrinter(w io.Writer, forceJSON bool, limit int) *printer {
	return &printer{w: w, table: !forceJSON && isTerminal(w), whole: limit == 1}
}

func (p *printer) print(m scan.Match) {
	if !p.table {
		enc := json.NewEncoder(p.w)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(m)
		return
	}
	value := preview(m.Value)
	if p.whole {
		value = ""
	}
	fmt.Fprintf(p.w, "%s  %-24s p%-3d %-12d %s\n", time.UnixMilli(m.Timestamp).Format("2006-01-02 15:04:05"),
		clean(m.Topic), m.Partition, m.Offset, value)
	// A single result is the thing being looked for: show all of it.
	if p.whole {
		var out bytes.Buffer
		if json.Indent(&out, []byte(m.Value), "", "  ") != nil {
			out.Reset()
			out.WriteString(clean(m.Value))
		}
		fmt.Fprintln(p.w, out.String())
	}
}
