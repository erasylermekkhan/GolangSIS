package task_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golangsis/internal/task"
)

// ctxBlockingProcessor is a ContextProcessor that blocks until its context is
// canceled (or, if release is non-nil, until release is closed). It reports
// every started call on the started channel and counts calls.
type ctxBlockingProcessor struct {
	started chan string
	release chan struct{} // nil: block until ctx is done
	calls   atomic.Int32
}

func newCtxBlockingProcessor() *ctxBlockingProcessor {
	return &ctxBlockingProcessor{started: make(chan string, 1000)}
}

func (p *ctxBlockingProcessor) Process(input string) (task.Result, error) {
	return p.ProcessContext(context.Background(), input)
}

func (p *ctxBlockingProcessor) ProcessContext(ctx context.Context, input string) (task.Result, error) {
	p.calls.Add(1)
	p.started <- input
	select {
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	case <-p.release:
		return task.TextAnalyzer{}.Process(input)
	}
}

func waitStarted(t *testing.T, started <-chan string) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting for a worker to start processing a task")
	}
}

func waitDone(t *testing.T, pool *task.Pool) {
	t.Helper()
	select {
	case <-pool.Done():
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting for the workers to exit")
	}
}

func TestTextAnalyzerProcessContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := task.TextAnalyzer{}.ProcessContext(ctx, strings.Repeat("word ", 5000))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ProcessContext() error = %v, want context.Canceled", err)
	}

	// Without cancellation the same call works and gives the normal result.
	res, err := task.TextAnalyzer{}.ProcessContext(context.Background(), "Hello Go world")
	if err != nil || res.Words != 3 {
		t.Fatalf("ProcessContext() = %+v, %v; want 3 words", res, err)
	}
}

func TestNewPoolRejectsNegativeTaskTimeout(t *testing.T) {
	svc := task.NewService(task.NewMemoryRepository(), task.TextAnalyzer{})
	pool, err := task.NewPool(svc, 2, 1, task.WithTaskTimeout(-time.Second))
	if !errors.Is(err, task.ErrInvalidConfig) || pool != nil {
		t.Fatalf("NewPool() = %v, %v; want nil, ErrInvalidConfig", pool, err)
	}
}

// A task that runs longer than the pool's task timeout is canceled and marked
// Failed with context.DeadlineExceeded; it is never marked Completed.
func TestTaskTimeoutMarksTaskFailed(t *testing.T) {
	proc := newCtxBlockingProcessor() // never finishes on its own
	svc := task.NewService(task.NewMemoryRepository(), proc)
	pool, err := task.NewPool(svc, 2, 5, task.WithTaskTimeout(20*time.Millisecond))
	if err != nil {
		t.Fatalf("NewPool() error: %v", err)
	}
	if pool.TaskTimeout() != 20*time.Millisecond {
		t.Fatalf("TaskTimeout() = %v", pool.TaskTimeout())
	}

	tk := mustCreate(t, svc, "slow task")
	mustSubmit(t, pool, tk.ID)
	waitStarted(t, proc.started)

	// Stop waits for the worker; the worker returns only because the timeout fires.
	pool.Stop()

	got := mustGet(t, svc, tk.ID)
	if got.Status != task.StatusFailed {
		t.Fatalf("status = %q, want %q", got.Status, task.StatusFailed)
	}
	if !strings.Contains(got.Error, context.DeadlineExceeded.Error()) {
		t.Fatalf("error = %q, want it to mention %q", got.Error, context.DeadlineExceeded)
	}
	if got.Result != (task.Result{}) {
		t.Fatalf("a timed-out task must not have a result, got %+v", got.Result)
	}
	if n := pool.ActiveWorkers(); n != 0 {
		t.Fatalf("ActiveWorkers() = %d after Stop, want 0", n)
	}
}

// Tasks that finish within the timeout are completed normally.
func TestTaskTimeoutDoesNotAffectFastTasks(t *testing.T) {
	svc := task.NewService(task.NewMemoryRepository(), task.TextAnalyzer{})
	pool, err := task.NewPool(svc, 2, 5, task.WithTaskTimeout(time.Minute))
	if err != nil {
		t.Fatalf("NewPool() error: %v", err)
	}
	tk := mustCreate(t, svc, "Hello Go world")
	mustSubmit(t, pool, tk.ID)
	pool.Stop()

	got := mustGet(t, svc, tk.ID)
	if got.Status != task.StatusCompleted || got.Result.Words != 3 {
		t.Fatalf("task = %+v, want completed with 3 words", got)
	}
}

// A processor that ignores the context still cannot turn a canceled task into
// a completed one: the result that arrives after cancellation is discarded.
func TestResultAfterCancellationIsDiscarded(t *testing.T) {
	g := newGatedProcessor() // plain Processor, ignores contexts
	svc := task.NewService(task.NewMemoryRepository(), g)
	tk := mustCreate(t, svc, "Hello Go world")

	ctx, cancel := context.WithCancel(context.Background())
	type outcome struct {
		tk  task.Task
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		got, err := svc.ProcessContext(ctx, tk.ID)
		done <- outcome{got, err}
	}()

	g.waitStarted(t)
	cancel() // canceled while the processor is running
	g.open() // the processor now returns a "successful" result

	out := <-done
	if !errors.Is(out.err, context.Canceled) {
		t.Fatalf("ProcessContext() error = %v, want context.Canceled", out.err)
	}
	if out.tk.Status != task.StatusFailed {
		t.Fatalf("returned status = %q, want failed", out.tk.Status)
	}
	wantStatus(t, svc, tk.ID, task.StatusFailed)
}

// An already-canceled context fails the task without calling the processor.
func TestProcessContextAlreadyCanceled(t *testing.T) {
	proc := newCtxBlockingProcessor()
	svc := task.NewService(task.NewMemoryRepository(), proc)
	tk := mustCreate(t, svc, "text")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.ProcessContext(ctx, tk.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("ProcessContext() error = %v, want context.Canceled", err)
	}
	if n := proc.calls.Load(); n != 0 {
		t.Fatalf("processor was called %d times, want 0", n)
	}
	wantStatus(t, svc, tk.ID, task.StatusFailed)
}

// Graceful shutdown: Shutdown waits until every accepted task (running and
// queued) is finished, then all workers have exited.
func TestShutdownFinishesAcceptedTasks(t *testing.T) {
	g := newGatedProcessor()
	svc, pool := newPool(t, g, 2, 5)

	var ids []int
	for _, in := range []string{"a b", "c d e", "f", "g h i j"} {
		tk := mustCreate(t, svc, in)
		mustSubmit(t, pool, tk.ID)
		ids = append(ids, tk.ID)
	}
	g.waitStarted(t)
	g.waitStarted(t) // both workers are busy, two tasks wait in the queue

	result := make(chan error, 1)
	go func() { result <- pool.Shutdown(context.Background()) }()

	select {
	case err := <-result:
		t.Fatalf("Shutdown() returned %v while tasks were still running", err)
	default:
	}

	g.open()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Shutdown() error: %v", err)
		}
	case <-time.After(waitTimeout):
		t.Fatal("Shutdown() did not return")
	}

	for _, id := range ids {
		wantStatus(t, svc, id, task.StatusCompleted)
	}
	if n := pool.ActiveWorkers(); n != 0 {
		t.Fatalf("ActiveWorkers() = %d after Shutdown, want 0", n)
	}
	select {
	case <-pool.Done():
	default:
		t.Fatal("Done() must be closed after a successful Shutdown")
	}
}

// When the shutdown deadline expires, Shutdown reports the timeout, cancels the
// unfinished tasks (they become Failed, never Completed, and are not left
// Queued/Processing), and the workers still exit (no goroutine leak).
func TestShutdownTimeoutCancelsUnfinishedTasks(t *testing.T) {
	proc := newCtxBlockingProcessor() // runs until its context is canceled
	svc := task.NewService(task.NewMemoryRepository(), proc)
	pool, err := task.NewPool(svc, 2, 5) // no per-task timeout
	if err != nil {
		t.Fatalf("NewPool() error: %v", err)
	}

	var ids []int
	for i := 0; i < 4; i++ {
		tk := mustCreate(t, svc, "task text")
		mustSubmit(t, pool, tk.ID)
		ids = append(ids, tk.ID)
	}
	waitStarted(t, proc.started)
	waitStarted(t, proc.started)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = pool.Shutdown(ctx)
	if !errors.Is(err, task.ErrShutdownTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown() error = %v, want ErrShutdownTimeout and DeadlineExceeded", err)
	}

	waitDone(t, pool)
	if n := pool.ActiveWorkers(); n != 0 {
		t.Fatalf("ActiveWorkers() = %d, want 0", n)
	}
	for _, id := range ids {
		got := mustGet(t, svc, id)
		if got.Status != task.StatusFailed {
			t.Fatalf("task %d status = %q, want failed", id, got.Status)
		}
		if !strings.Contains(got.Error, context.Canceled.Error()) {
			t.Fatalf("task %d error = %q, want it to mention %q", id, got.Error, context.Canceled)
		}
	}
	// The two queued tasks were failed without being processed.
	if n := proc.calls.Load(); n != 2 {
		t.Fatalf("processor was called %d times, want 2", n)
	}
}

// As soon as Shutdown begins, new submissions are rejected, even while
// accepted tasks are still being processed.
func TestSubmitRejectedOnceShutdownBegins(t *testing.T) {
	g := newGatedProcessor()
	svc, pool := newPool(t, g, 2, 5)

	running := mustCreate(t, svc, "long task")
	mustSubmit(t, pool, running.ID)
	g.waitStarted(t)

	result := make(chan error, 1)
	go func() { result <- pool.Shutdown(context.Background()) }()

	// Shutdown closes the queue first and then waits for the blocked worker.
	// Keep submitting fresh tasks until the pool says it is stopped.
	deadline := time.Now().Add(waitTimeout)
	for {
		tk := mustCreate(t, svc, "new task")
		err := pool.Submit(tk.ID)
		if errors.Is(err, task.ErrPoolStopped) {
			wantStatus(t, svc, tk.ID, task.StatusPending) // rejected task is untouched
			break
		}
		if err != nil && !errors.Is(err, task.ErrQueueFull) {
			t.Fatalf("Submit() error = %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatal("Submit() was never rejected after Shutdown began")
		}
	}

	// The accepted task is still running: shutdown has not finished.
	wantStatus(t, svc, running.ID, task.StatusProcessing)
	g.open()
	if err := <-result; err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}
	wantStatus(t, svc, running.ID, task.StatusCompleted)
}

// Shutdown and Stop can be mixed and repeated without panics.
func TestShutdownIsIdempotent(t *testing.T) {
	_, pool := newPool(t, task.TextAnalyzer{}, 2, 1)
	for i := 0; i < 3; i++ {
		if err := pool.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() #%d error: %v", i+1, err)
		}
	}
	pool.Stop()
}
