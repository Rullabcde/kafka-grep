package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"kafkagrep/internal/config"
)

// A web page can point its own domain at 127.0.0.1 (DNS rebinding), so only
// names that cannot be hijacked that way are served.
func TestHostCheck(t *testing.T) {
	h, err := New(config.Config{Listen: "kg.lan:8080", AllowedHosts: []string{"kg.internal"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for host, want := range map[string]int{
		"localhost:8080": 200, "127.0.0.1": 200, "[::1]:8080": 200, "10.0.0.5:8080": 200,
		"kg.lan:8080": 200, "KG.INTERNAL": 200,
		"evil.example": 403, "evil.example:8080": 403, "localhost.evil.example": 403, "": 403,
	} {
		for _, path := range []string{"/", "/api/search?topics=t"} {
			if want == http.StatusOK && path != "/" {
				continue // needs a broker
			}
			r := httptest.NewRequest("GET", path, nil)
			r.Host = host
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != want {
				t.Errorf("Host %q %s: %d, want %d", host, path, w.Code, want)
			}
		}
	}
}
