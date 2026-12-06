// Command sis runs the SIS text-analysis service (Checkpoint 3): an HTTP API
// in front of a worker pool with a bounded queue.
//
// Usage:
//
//	go run ./cmd/sis -addr :8080 -workers 3 -queue 10 -task-timeout 5s -shutdown-timeout 10s
//
// Press Ctrl+C (SIGINT) or send SIGTERM to shut the server down gracefully.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"golangsis/internal/app"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := app.DefaultConfig()
	flag.StringVar(&cfg.Addr, "addr", cfg.Addr, "HTTP listen address")
	flag.IntVar(&cfg.Workers, "workers", cfg.Workers, "number of worker goroutines")
	flag.IntVar(&cfg.QueueSize, "queue", cfg.QueueSize, "capacity of the task queue")
	flag.DurationVar(&cfg.TaskTimeout, "task-timeout", cfg.TaskTimeout, "maximum processing time of one task (0 = no limit)")
	flag.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", cfg.ShutdownTimeout, "maximum time for graceful shutdown")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	// ctx is canceled on the first Ctrl+C / SIGTERM; that starts the graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a, err := app.New(cfg, nil, logger)
	if err != nil {
		return err
	}
	if err := a.Run(ctx); err != nil {
		return err
	}
	logger.Info("bye")
	return nil
}
