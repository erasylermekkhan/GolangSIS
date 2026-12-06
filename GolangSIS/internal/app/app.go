// Package app wires the SIS application together: repository, service,
// worker pool and HTTP server, and coordinates the graceful shutdown.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"golangsis/internal/api"
	"golangsis/internal/task"
)

// Config holds the settings of the application.
type Config struct {
	Addr            string        // TCP address to listen on, e.g. ":8080"
	Workers         int           // number of worker goroutines
	QueueSize       int           // capacity of the bounded task queue
	TaskTimeout     time.Duration // max processing time of one task (0 = no limit)
	ShutdownTimeout time.Duration // max time for the whole graceful shutdown
}

// DefaultConfig returns the default settings.
func DefaultConfig() Config {
	return Config{
		Addr:            ":8080",
		Workers:         task.DefaultWorkers,
		QueueSize:       task.DefaultQueueSize,
		TaskTimeout:     task.DefaultTaskTimeout,
		ShutdownTimeout: 10 * time.Second,
	}
}

// App is a running SIS application.
type App struct {
	cfg    Config
	log    *slog.Logger
	svc    *task.Service
	pool   *task.Pool
	server *http.Server
	ln     net.Listener
}

// New creates the application and opens the listening socket, but does not
// serve requests yet (call Run). processor may be nil: TextAnalyzer is used then.
func New(cfg Config, processor task.Processor, logger *slog.Logger) (*App, error) {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if processor == nil {
		processor = task.TextAnalyzer{}
	}
	if cfg.ShutdownTimeout <= 0 {
		return nil, fmt.Errorf("%w: shutdown timeout must be positive, got %v", task.ErrInvalidConfig, cfg.ShutdownTimeout)
	}

	svc := task.NewService(task.NewMemoryRepository(), processor)
	pool, err := task.NewPool(svc, cfg.Workers, cfg.QueueSize, task.WithTaskTimeout(cfg.TaskTimeout))
	if err != nil {
		return nil, err
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		pool.Stop()
		return nil, fmt.Errorf("listen on %s: %w", cfg.Addr, err)
	}

	server := &http.Server{
		Handler: api.New(svc, pool, logger),
		// Timeouts protect the server from slow or stuck clients.
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return &App{cfg: cfg, log: logger, svc: svc, pool: pool, server: server, ln: ln}, nil
}

// Addr returns the address the application listens on (useful with port 0).
func (a *App) Addr() string { return a.ln.Addr().String() }

// Service returns the task service (used by tests).
func (a *App) Service() *task.Service { return a.svc }

// Pool returns the worker pool (used by tests).
func (a *App) Pool() *task.Pool { return a.pool }

// Run serves HTTP requests until ctx is canceled (e.g. by SIGINT/SIGTERM),
// then shuts the application down gracefully:
//
//  1. the HTTP server stops accepting connections and waits for the requests
//     that are in progress (http.Server.Shutdown);
//  2. the worker pool stops accepting tasks, finishes the accepted ones and its
//     workers exit (task.Pool.Shutdown).
//
// Both steps share one deadline of cfg.ShutdownTimeout. If it expires, the
// remaining tasks are canceled (marked Failed) and Run returns an error
// wrapping task.ErrShutdownTimeout or context.DeadlineExceeded.
func (a *App) Run(ctx context.Context) error {
	serveErr := make(chan error, 1)
	go func() {
		a.log.Info("http server started", "addr", a.Addr(),
			"workers", a.pool.Workers(), "queue", a.pool.QueueCapacity(), "task_timeout", a.cfg.TaskTimeout)
		err := a.server.Serve(a.ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil // normal result of Shutdown
		}
		serveErr <- err
	}()

	var runErr error
	select {
	case <-ctx.Done():
		a.log.Info("shutdown started", "reason", context.Cause(ctx))
	case err := <-serveErr:
		// The server failed on its own; still stop the pool cleanly.
		runErr = fmt.Errorf("http server: %w", err)
		serveErr = nil
	}

	// A fresh context: ctx is already canceled, but shutdown needs its own deadline.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownTimeout)
	defer cancel()

	return errors.Join(runErr, a.shutdown(shutdownCtx, serveErr))
}

func (a *App) shutdown(ctx context.Context, serveErr <-chan error) error {
	var errs []error

	// Step 1: stop HTTP. After this no handler can call Pool.Submit any more.
	if err := a.server.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("http server shutdown: %w", err))
		_ = a.server.Close() // deadline expired: drop the remaining connections
	}
	if serveErr != nil {
		if err := <-serveErr; err != nil {
			errs = append(errs, fmt.Errorf("http server: %w", err))
		}
	}
	a.log.Info("http server stopped")

	// Step 2: stop the worker pool, letting accepted tasks finish.
	if err := a.pool.Shutdown(ctx); err != nil {
		errs = append(errs, err)
		a.log.Error("worker pool shutdown timed out, unfinished tasks were canceled", "err", err)
	} else {
		a.log.Info("worker pool stopped, all accepted tasks finished")
	}
	return errors.Join(errs...)
}
