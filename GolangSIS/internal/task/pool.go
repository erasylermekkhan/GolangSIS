package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Worker pool defaults and limits.
const (
	// MinWorkers is the smallest allowed number of worker goroutines.
	MinWorkers = 2
	// DefaultWorkers is the default number of workers.
	DefaultWorkers = 3
	// DefaultQueueSize is the default queue capacity.
	DefaultQueueSize = 10
	// DefaultTaskTimeout is the default maximum processing time of one task.
	DefaultTaskTimeout = 5 * time.Second
)

// Errors of the worker pool. Callers can check them with errors.Is.
var (
	ErrQueueFull       = errors.New("task queue is full")
	ErrPoolStopped     = errors.New("worker pool is stopped")
	ErrInvalidConfig   = errors.New("invalid worker pool configuration")
	ErrShutdownTimeout = errors.New("worker pool shutdown timed out")
)

// PoolOption changes an optional setting of a Pool. It is passed to NewPool.
type PoolOption func(*Pool) error

// WithTaskTimeout limits how long a worker may process one task. When the
// timeout expires, the task's context is canceled and the task becomes Failed
// with context.DeadlineExceeded. A timeout of 0 means "no timeout".
func WithTaskTimeout(d time.Duration) PoolOption {
	return func(p *Pool) error {
		if d < 0 {
			return fmt.Errorf("%w: task timeout must not be negative, got %v", ErrInvalidConfig, d)
		}
		p.taskTimeout = d
		return nil
	}
}

// Pool processes tasks asynchronously with a fixed number of worker goroutines.
//
// Tasks are submitted by ID into a bounded channel (the queue). Workers receive
// IDs from the queue and process the tasks through Service.
//
// Ownership of shared things:
//   - queue: written by Submit, read by the workers, closed only by closeQueue;
//   - mu + closed: make Submit and Stop/Shutdown safe to run at the same time;
//   - task data: lives in the Repository, which has its own lock;
//   - wg + done: done is closed when every worker goroutine has exited;
//   - ctx/cancel: the pool's own context. Every task gets a child of it, so
//     cancel() aborts all running and still-queued tasks (forced shutdown).
//     It is NOT derived from any HTTP request: a client that disconnects
//     never cancels a task that was already accepted.
//
// Submit never blocks: when the queue is full it returns ErrQueueFull.
type Pool struct {
	svc         *Service
	queue       chan int
	workers     int
	taskTimeout time.Duration

	wg     sync.WaitGroup
	done   chan struct{} // closed when all workers have exited
	active atomic.Int32  // number of worker goroutines that have not exited yet

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.RWMutex // guards closed and the closing of queue
	closed bool
}

// NewPool creates a pool with the given number of workers and queue capacity
// and starts the workers immediately. Optional settings are given as options,
// e.g. NewPool(svc, 3, 10, WithTaskTimeout(2*time.Second)).
func NewPool(svc *Service, workers, queueSize int, opts ...PoolOption) (*Pool, error) {
	if svc == nil {
		return nil, fmt.Errorf("%w: service is nil", ErrInvalidConfig)
	}
	if workers < MinWorkers {
		return nil, fmt.Errorf("%w: need at least %d workers, got %d", ErrInvalidConfig, MinWorkers, workers)
	}
	if queueSize < 1 {
		return nil, fmt.Errorf("%w: queue capacity must be at least 1, got %d", ErrInvalidConfig, queueSize)
	}

	p := &Pool{
		svc:     svc,
		queue:   make(chan int, queueSize),
		workers: workers,
		done:    make(chan struct{}),
	}
	for _, opt := range opts {
		if err := opt(p); err != nil {
			return nil, err
		}
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())

	p.wg.Add(workers)
	p.active.Add(int32(workers)) // counted before the goroutines start, so the value is stable
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	// Turns "all workers exited" into a channel, so Shutdown can wait for it
	// with a select together with a deadline. This goroutine ends with the workers.
	go func() {
		p.wg.Wait()
		close(p.done)
	}()
	return p, nil
}

// worker takes task IDs from the queue until the queue is closed and empty.
func (p *Pool) worker() {
	defer p.wg.Done()
	defer p.active.Add(-1)

	for id := range p.queue {
		p.processOne(id)
	}
}

// processOne processes one task with its own context: a child of the pool
// context, limited by the task timeout. cancel is always called, so the timer
// of WithTimeout is released as soon as the task is finished.
func (p *Pool) processOne(id int) {
	ctx, cancel := p.taskContext()
	defer cancel()
	// The outcome (Completed, or Failed with the reason) is stored in the task itself.
	// An error here means the task is no longer queued, so there is nothing to do.
	_ = p.svc.processQueued(ctx, id)
}

func (p *Pool) taskContext() (context.Context, context.CancelFunc) {
	if p.taskTimeout > 0 {
		return context.WithTimeout(p.ctx, p.taskTimeout)
	}
	return context.WithCancel(p.ctx)
}

// Submit accepts an existing pending task for asynchronous processing and returns
// immediately, without waiting for the processing to finish.
//
// It returns:
//   - ErrPoolStopped if Stop or Shutdown has been called;
//   - ErrNotFound if the task does not exist;
//   - ErrInvalidTransition if the task is not pending (queued, processing, completed, failed);
//   - ErrQueueFull if the queue has no free space. The task then stays Pending
//     and can be submitted again later.
func (p *Pool) Submit(id int) error {
	// The read lock is held during the whole submission. closeQueue needs the write
	// lock to close the queue, so the queue cannot be closed in the middle of the send
	// below ("send on closed channel" is impossible). Many Submit calls can still
	// run in parallel because they share the read lock.
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return fmt.Errorf("submit task %d: %w", id, ErrPoolStopped)
	}

	// Atomically Pending -> Queued. If two goroutines submit the same task,
	// only one of them wins; the other gets ErrInvalidTransition.
	if _, err := p.svc.repo.Modify(id, func(t *Task) error { return t.Enqueue() }); err != nil {
		return fmt.Errorf("submit task %d: %w", id, err)
	}

	select {
	case p.queue <- id:
		return nil
	default:
		// Queue is full: undo the state change so the task does not look queued.
		// No worker can have seen this task, because it was never put in the queue.
		if _, err := p.svc.repo.Modify(id, func(t *Task) error { return t.Unqueue() }); err != nil {
			return fmt.Errorf("submit task %d: %w (rollback failed: %v)", id, ErrQueueFull, err)
		}
		return fmt.Errorf("submit task %d: %w", id, ErrQueueFull)
	}
}

// closeQueue stops accepting new tasks. It is safe to call many times:
// the queue is closed exactly once.
func (p *Pool) closeQueue() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
}

// Stop stops accepting new tasks, lets the workers finish every task that was
// already accepted (queued or being processed) and waits until all workers exit.
// It waits without a deadline; use Shutdown to limit the waiting time.
//
// Stop is safe to call several times and from several goroutines: the queue is
// closed only once and every call returns after all workers have terminated.
func (p *Pool) Stop() {
	p.closeQueue()
	<-p.done
	p.cancel() // releases the pool context; nothing is running any more
}

// Shutdown is the graceful shutdown with a deadline:
//
//  1. new submissions are rejected with ErrPoolStopped (the queue is closed);
//  2. the workers keep processing every task that was already accepted;
//  3. Shutdown waits until all workers exit, or until ctx is done.
//
// If ctx is done first, the pool context is canceled: the running tasks are
// interrupted and the tasks still in the queue are marked Failed (with
// context.Canceled) without being processed, so no task is left Queued or
// Processing and no task is wrongly marked Completed. Shutdown then returns
// an error wrapping ErrShutdownTimeout and ctx.Err() without waiting any
// longer; Done() is closed when the workers have actually exited.
//
// Shutdown is safe to call several times and together with Stop.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.closeQueue()

	select {
	case <-p.done:
		p.cancel()
		return nil
	case <-ctx.Done():
		p.cancel() // force: abort running tasks, fail the queued ones
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}

// Done returns a channel that is closed when every worker goroutine has exited.
func (p *Pool) Done() <-chan struct{} { return p.done }

// Workers returns the number of worker goroutines the pool was started with.
func (p *Pool) Workers() int { return p.workers }

// ActiveWorkers returns the number of worker goroutines that are still running.
// It is 0 after Stop has returned.
func (p *Pool) ActiveWorkers() int { return int(p.active.Load()) }

// QueueCapacity returns the maximum number of tasks that can wait in the queue.
func (p *Pool) QueueCapacity() int { return cap(p.queue) }

// QueueLen returns the number of tasks currently waiting in the queue.
func (p *Pool) QueueLen() int { return len(p.queue) }

// TaskTimeout returns the maximum processing time of one task (0 = no limit).
func (p *Pool) TaskTimeout() time.Duration { return p.taskTimeout }
