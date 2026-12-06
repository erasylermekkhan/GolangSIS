package task

import (
	"context"
	"fmt"
)

// Service contains the application logic: it ties together storage and processing.
// A Service is safe for concurrent use as long as its Repository and Processor are.
type Service struct {
	repo      Repository
	processor Processor
}

// NewService builds a Service from a repository and a processor.
func NewService(repo Repository, processor Processor) *Service {
	return &Service{repo: repo, processor: processor}
}

// Create validates the input and stores a new pending task.
func (s *Service) Create(input string) (Task, error) {
	t, err := s.repo.Create(input)
	if err != nil {
		return Task{}, fmt.Errorf("create task: %w", err)
	}
	return t, nil
}

// Get returns the task with the given ID.
func (s *Service) Get(id int) (Task, error) {
	t, err := s.repo.Get(id)
	if err != nil {
		return Task{}, fmt.Errorf("get task %d: %w", id, err)
	}
	return t, nil
}

// List returns all tasks.
func (s *Service) List() []Task {
	return s.repo.List()
}

// Process runs a pending task synchronously in the calling goroutine:
// Pending -> Processing -> Completed (or Failed if the processor returns an error).
// Processing a task that is not Pending (including a task that is queued for the
// worker pool) returns ErrInvalidTransition.
func (s *Service) Process(id int) (Task, error) {
	return s.ProcessContext(context.Background(), id)
}

// ProcessContext is Process with a context. If ctx is canceled or its deadline
// expires before the processing finishes, the task becomes Failed (never Completed)
// and the returned error wraps ctx.Err().
func (s *Service) ProcessContext(ctx context.Context, id int) (Task, error) {
	t, err := s.begin(id, StatusPending)
	if err != nil {
		return t, fmt.Errorf("process task %d: %w", id, err)
	}
	return s.run(ctx, t)
}

// Delete removes a task. It is used by the HTTP layer to remove a task that was
// created but could not be submitted to the pool (queue full or pool stopped), so
// that no orphan pending task is left behind.
func (s *Service) Delete(id int) error {
	if err := s.repo.Delete(id); err != nil {
		return fmt.Errorf("delete task %d: %w", id, err)
	}
	return nil
}

// processQueued is called by a pool worker for a task taken from the queue:
// Queued -> Processing -> Completed (or Failed). The outcome is stored in the task,
// so the returned error is only informative.
//
// ctx belongs to the pool (never to an HTTP request): it carries the per-task
// timeout and is canceled on a forced shutdown.
func (s *Service) processQueued(ctx context.Context, id int) error {
	t, err := s.begin(id, StatusQueued)
	if err != nil {
		return fmt.Errorf("process queued task %d: %w", id, err)
	}
	_, err = s.run(ctx, t)
	return err
}

// begin atomically moves the task from the expected status to Processing.
// The check and the change happen under the repository lock, so when several
// goroutines try to start the same task, exactly one of them succeeds.
func (s *Service) begin(id int, from Status) (Task, error) {
	return s.repo.Modify(id, func(t *Task) error {
		if t.Status != from {
			return fmt.Errorf("%w: task %d is %q, expected %q", ErrInvalidTransition, t.ID, t.Status, from)
		}
		return t.Start()
	})
}

// run processes a task that is already in the Processing state and stores the outcome.
// The processor runs without holding any lock, so other tasks are processed in parallel.
//
// If ctx is canceled or expires, the task is marked Failed with the context error.
// This is also checked after the processor returns: a result that arrived after the
// deadline is discarded, so a timed-out task is never reported as Completed.
func (s *Service) run(ctx context.Context, t Task) (Task, error) {
	res, procErr := s.execute(ctx, t.Input)
	if procErr == nil {
		procErr = ctx.Err()
	}
	if procErr != nil {
		failed, err := s.repo.Modify(t.ID, func(t *Task) error { return t.Fail(procErr) })
		if err != nil {
			return failed, err
		}
		return failed, fmt.Errorf("process task %d: %w", t.ID, procErr)
	}

	done, err := s.repo.Modify(t.ID, func(t *Task) error { return t.Complete(res) })
	if err != nil {
		return done, err
	}
	return done, nil
}

// execute calls the processor, giving it the context when it can use one.
func (s *Service) execute(ctx context.Context, input string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err // already canceled: do not start the work at all
	}
	if cp, ok := s.processor.(ContextProcessor); ok {
		return cp.ProcessContext(ctx, input)
	}
	return s.processor.Process(input)
}
