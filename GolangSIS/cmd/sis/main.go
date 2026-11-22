// Command sis is a small demo of the SIS project (Checkpoint 2):
// it creates text-analysis tasks, processes them concurrently with a worker pool
// and prints the results.
package main

import (
	"errors"
	"fmt"
	"os"

	"golangsis/internal/task"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	svc := task.NewService(task.NewMemoryRepository(), task.TextAnalyzer{})

	pool, err := task.NewPool(svc, task.DefaultWorkers, task.DefaultQueueSize)
	if err != nil {
		return err
	}
	fmt.Printf("worker pool started: %d workers, queue capacity %d\n\n", pool.Workers(), pool.QueueCapacity())

	inputs := []string{
		"Hello Go world",
		"Go is simple. Go is fast. Go is fun!",
		"Goroutines and channels make concurrency easy",
		"   ", // invalid: whitespace only
		"Привет, мир! Привет, Go!",
		"one two three\nfour five six\nseven",
	}

	// Create tasks and submit them. Submit returns immediately: the workers
	// process the tasks in the background.
	var ids []int
	for _, input := range inputs {
		t, err := svc.Create(input)
		if err != nil {
			fmt.Printf("create %q: rejected: %v\n", input, err)
			continue
		}
		if err := pool.Submit(t.ID); err != nil {
			fmt.Printf("task #%d: submit failed: %v\n", t.ID, err)
			continue
		}
		fmt.Printf("task #%d submitted\n", t.ID)
		ids = append(ids, t.ID)
	}

	// Submitting the same task again is an invalid operation.
	if len(ids) > 0 {
		if err := pool.Submit(ids[0]); errors.Is(err, task.ErrInvalidTransition) {
			fmt.Println("\nsubmit the same task again:", err)
		}
	}

	// Stop: no new tasks are accepted, accepted tasks are finished, workers exit.
	pool.Stop()
	fmt.Printf("\nworker pool stopped, active workers: %d\n\n", pool.ActiveWorkers())

	for _, t := range svc.List() {
		fmt.Printf("task #%d (%s): %q\n  %+v\n", t.ID, t.Status, t.Input, t.Result)
	}

	// After Stop the pool rejects new submissions.
	t, err := svc.Create("one more task")
	if err != nil {
		return err
	}
	if err := pool.Submit(t.ID); errors.Is(err, task.ErrPoolStopped) {
		fmt.Println("\nsubmit after stop:", err)
	}
	return nil
}
