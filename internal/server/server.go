// Package server serves the web UI and the search API.
package server

import (
	"net"
	"net/http"
	"strings"

	"kafkagrep/internal/config"
	"kafkagrep/internal/index"
)

type Server struct {
	cfg      config.Config
	store    *index.Store // nil without an index
	indexers []*index.Indexer
}

// New returns the HTTP handler for the UI and API.
func New(cfg config.Config, store *index.Store, indexers []*index.Indexer) (http.Handler, error) {
	s := &Server{cfg: cfg, store: store, indexers: indexers}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/search", s.search)
	mux.HandleFunc("GET /api/lookup", s.lookup)
	mux.HandleFunc("GET /api/topics", s.topics)
	mux.Handle("/fonts/", fontHandler())
	mux.Handle("/", UIHandler())
	return s.checkHost(mux), nil
}

// checkHost refuses names an outside web page could point at this server (DNS
// rebinding): there is no authentication behind it. IP addresses and localhost
// cannot be rebound; any other name has to be configured.
func (s *Server) checkHost(next http.Handler) http.Handler {
	allowed := map[string]bool{"localhost": true}
	for _, h := range append([]string{hostname(s.cfg.Listen)}, s.cfg.AllowedHosts...) {
		if h != "" {
			allowed[strings.ToLower(h)] = true
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := strings.ToLower(hostname(r.Host))
		if !allowed[host] && net.ParseIP(host) == nil {
			http.Error(w, "host tidak diizinkan; tambahkan ke \"allowed_hosts\" di config", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// hostname strips the port and IPv6 brackets.
func hostname(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return h
	}
	return strings.Trim(hostport, "[]")
}
