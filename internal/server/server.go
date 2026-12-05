// Package server serves the web UI and the search API.
package server

import (
	"net/http"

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
	return mux, nil
}
