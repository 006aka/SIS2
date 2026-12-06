package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const ShutdownTimeout = 10 * time.Second

// Shut down HTTP and workers under the same deadline. Accepted work can drain
// while active HTTP handlers finish.
func shutdownApplication(ctx context.Context, server *http.Server, p *Pool) error {
	p.StopAccepting()
	poolErr := make(chan error, 1)
	go func() { poolErr <- p.ShutdownContext(ctx) }()
	httpErr := server.Shutdown(ctx)
	if httpErr != nil {
		_ = server.Close()
	}
	workerErr := <-poolErr
	if workerErr != nil {
		// Give cooperative workers a short, bounded opportunity to record failure
		// and exit after their application context has been canceled.
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		select {
		case <-p.done:
		case <-cleanup.Done():
			workerErr = errors.Join(workerErr, errors.New("workers did not stop after cancellation"))
		}
	}
	return errors.Join(httpErr, workerErr)
}
func run() error {
	p := NewTextPool()
	addr := os.Getenv("TEXTWORKER_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	server := &http.Server{Addr: addr, Handler: NewHandler(p), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("Text Worker API listening on %s", addr)
		serverErr <- server.ListenAndServe()
	}()
	var err error
	serverReturned := false
	select {
	case <-signalCtx.Done():
		log.Println("Shutting down...")
	case err = <-serverErr:
		serverReturned = true
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), ShutdownTimeout)
	defer cancel()
	shutdownErr := shutdownApplication(ctx, server, p)
	if !serverReturned {
		select {
		case serveErr := <-serverErr:
			if !errors.Is(serveErr, http.ErrServerClosed) {
				err = serveErr
			}
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	return errors.Join(err, shutdownErr)
}
func main() {
	if err := run(); err != nil {
		log.Printf("Application stopped with error: %v", err)
		os.Exit(1)
	}
	log.Println("Shutdown complete")
}
