package server

import (
	"regexp"
	"strings"
	"testing"

	"kafkagrep/internal/config"
)

func TestUIAssets(t *testing.T) {
	cfg := config.Config{Brokers: []string{"127.0.0.1:1"}}
	remote := regexp.MustCompile(`(src=|href=|url\()\s*["']?(https?:)?//`)
	for path, want := range map[string]string{
		"/": "text/html", "/app.css": "text/css", "/app.js": "text/javascript", "/fonts/geist-400.woff2": "font/woff2",
	} {
		code, ctype, body := get(t, cfg, path)
		if code != 200 || !strings.HasPrefix(ctype, want) {
			t.Errorf("%s: %d %s", path, code, ctype)
		}
		if remote.MatchString(body) && !strings.HasSuffix(path, ".woff2") {
			t.Errorf("%s loads a remote asset", path)
		}
	}
	if code, _, _ := get(t, cfg, "/nope"); code != 404 {
		t.Errorf("unknown path: %d", code)
	}
}
