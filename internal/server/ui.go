package server

import (
	"embed"
	"net/http"
)

//go:embed web/index.html web/app.css web/app.js
var pageFS embed.FS

var pages = map[string]struct{ file, contentType string }{
	"/":        {"web/index.html", "text/html; charset=utf-8"},
	"/app.css": {"web/app.css", "text/css; charset=utf-8"},
	"/app.js":  {"web/app.js", "text/javascript; charset=utf-8"},
}

// UIHandler serves the embedded page.
func UIHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page, ok := pages[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		b, err := pageFS.ReadFile(page.file)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", page.contentType)
		w.Header().Set("Cache-Control", "no-cache")
		// Message content is untrusted: no inline or remote code may run.
		w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'")
		_, _ = w.Write(b)
	})
}
