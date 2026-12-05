package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"kafkagrep/internal/config"
	"kafkagrep/internal/index"
	"kafkagrep/internal/server"
)

// serve runs the web UI, the API and one indexer per configured topic.
func serve(ctx context.Context, cfg config.Config, stderr io.Writer) error {
	store, err := index.Open(cfg.DataDir)
	if err != nil {
		return err
	}
	defer store.Close()
	var indexers []*index.Indexer
	for _, t := range cfg.Index {
		indexers = append(indexers, index.NewIndexer(store, cfg.Brokers, t))
	}
	h, err := server.New(cfg, store, indexers)
	if err != nil {
		return err
	}
	l, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait() // before the store closes
	defer cancel()
	for _, ix := range indexers {
		wg.Go(func() { _ = ix.Run(ctx) })
	}
	srv := &http.Server{
		Handler: h, ReadHeaderTimeout: 10 * time.Second,
		// Running searches stop when the server is asked to.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		timeout, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if srv.Shutdown(timeout) != nil {
			_ = srv.Close()
		}
	}()
	fmt.Fprintf(stderr, "web UI: http://%s · index: %d topic di %s\n", l.Addr(), len(indexers), cfg.DataDir)
	err = srv.Serve(l)
	cancel()
	<-stopped
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
