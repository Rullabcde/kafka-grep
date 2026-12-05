// Package server serves the web UI and the search API.
package server

import (
	"net/http"

	"kafkagrep/internal/config"
)

type Server struct {
	cfg config.Config
}

// New returns the HTTP handler for the UI and API.
func New(cfg config.Config) (http.Handler, error) {
	s := &Server{cfg: cfg}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/search", s.search)
	mux.Handle("/fonts/", fontHandler())
	mux.Handle("/", UIHandler())
	return mux, nil
}
