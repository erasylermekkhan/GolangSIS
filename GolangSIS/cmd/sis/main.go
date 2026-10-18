// Command sis is a small demo of the SIS project (Checkpoint 1):
// it creates several text-analysis tasks, processes them and prints the results.
package main

import (
	"errors"
	"fmt"

	"golangsis/internal/task"
)

func main() {
	svc := task.NewService(task.NewMemoryRepository(), task.TextAnalyzer{})

	inputs := []string{
		"Hello Go world",
		"Go is simple. Go is fast. Go is fun!",
		"   ", // invalid: whitespace only
	}

	for _, input := range inputs {
		t, err := svc.Create(input)
		if err != nil {
			fmt.Printf("create %q: rejected: %v\n", input, err)
			continue
		}
		fmt.Printf("created task #%d (%s)\n", t.ID, t.Status)
	}

	fmt.Println()
	for _, t := range svc.List() {
		done, err := svc.Process(t.ID)
		if err != nil {
			fmt.Printf("task #%d: error: %v\n", t.ID, err)
			continue
		}
		fmt.Printf("task #%d (%s): %q\n  %+v\n", done.ID, done.Status, done.Input, done.Result)
	}

	fmt.Println()

	// Invalid operation: processing a completed task again.
	if _, err := svc.Process(1); errors.Is(err, task.ErrInvalidTransition) {
		fmt.Println("process task #1 again:", err)
	}

	// Request for a task that does not exist.
	if _, err := svc.Get(999); errors.Is(err, task.ErrNotFound) {
		fmt.Println("get task #999:", err)
	}
}
