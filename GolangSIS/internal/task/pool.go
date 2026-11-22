package task

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Worker pool defaults and limits.
const (
	// MinWorkers is the smallest allowed number of worker goroutines.
	MinWorkers = 2
	// DefaultWorkers is the number of workers used by the demo program.
	DefaultWorkers = 3
	// DefaultQueueSize is the queue capacity used by the demo program.
	DefaultQueueSize = 10
)

// Errors of the worker pool. Callers can check them with errors.Is.
var (
	ErrQueueFull     = errors.New("task queue is full")
	ErrPoolStopped   = errors.New("worker pool is stopped")
	ErrInvalidConfig = errors.New("invalid worker pool configuration")
)

// Pool processes tasks asynchronously with a fixed number of worker goroutines.
//
// Tasks are submitted by ID into a bounded channel (the queue). Workers receive
// IDs from the queue and process the tasks through Service.
//
// Ownership of shared things:
//   - queue: written by Submit, read by the workers, closed only by Stop;
//   - mu + closed: make Submit and Stop safe to run at the same time;
//   - task data: lives in the Repository, which has its own lock;
//   - wg: lets Stop wait until every worker goroutine has exited.
//
// Submit never blocks: when the queue is full it returns ErrQueueFull.
type Pool struct {
	svc     *Service
	queue   chan int
	workers int
	wg      sync.WaitGroup
	active  atomic.Int32 // number of worker goroutines that have not exited yet

	mu     sync.RWMutex // guards closed and the closing of queue
	closed bool
}

// NewPool creates a pool with the given number of workers and queue capacity
// and starts the workers immediately.
func NewPool(svc *Service, workers, queueSize int) (*Pool, error) {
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
	}

	p.wg.Add(workers)
	p.active.Add(int32(workers)) // counted before the goroutines start, so the value is stable
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	return p, nil
}

// worker takes task IDs from the queue until the queue is closed and empty.
func (p *Pool) worker() {
	defer p.wg.Done()
	defer p.active.Add(-1)

	for id := range p.queue {
		// The result is stored in the task itself (Completed or Failed).
		// An error here means the task is no longer queued, so there is nothing to do.
		_ = p.svc.processQueued(id)
	}
}

// Submit accepts an existing pending task for asynchronous processing and returns
// immediately, without waiting for the processing to finish.
//
// It returns:
//   - ErrPoolStopped if Stop has been called;
//   - ErrNotFound if the task does not exist;
//   - ErrInvalidTransition if the task is not pending (queued, processing, completed, failed);
//   - ErrQueueFull if the queue has no free space. The task then stays Pending
//     and can be submitted again later.
func (p *Pool) Submit(id int) error {
	// The read lock is held during the whole submission. Stop needs the write lock
	// to close the queue, so the queue cannot be closed in the middle of the send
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

// Stop stops accepting new tasks, lets the workers finish every task that was
// already accepted (queued or being processed) and waits until all workers exit.
//
// Stop is safe to call several times and from several goroutines: the queue is
// closed only once and every call returns after all workers have terminated.
func (p *Pool) Stop() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue) // Stop is the only place that closes the queue
	}
	p.mu.Unlock()

	// Wait outside the lock: workers never take p.mu, but there is no reason to
	// make Submit callers wait for the workers to drain the queue.
	p.wg.Wait()
}

// Workers returns the number of worker goroutines the pool was started with.
func (p *Pool) Workers() int { return p.workers }

// ActiveWorkers returns the number of worker goroutines that are still running.
// It is 0 after Stop has returned.
func (p *Pool) ActiveWorkers() int { return int(p.active.Load()) }

// QueueCapacity returns the maximum number of tasks that can wait in the queue.
func (p *Pool) QueueCapacity() int { return cap(p.queue) }

// QueueLen returns the number of tasks currently waiting in the queue.
func (p *Pool) QueueLen() int { return len(p.queue) }
