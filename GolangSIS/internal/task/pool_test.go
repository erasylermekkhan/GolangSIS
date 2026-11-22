package task_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golangsis/internal/task"
)

// waitTimeout is only a safety net: a broken implementation makes a test fail
// instead of hanging forever. It is never used to "wait until something happens".
const waitTimeout = 5 * time.Second

// gatedProcessor is a Processor whose calls block until the test opens the gate.
// It tells the test when a call has started, and counts how many calls run at once.
type gatedProcessor struct {
	started chan string   // receives the input of every call that has started
	release chan struct{} // closed by open() to let all calls finish
	inner   task.Processor

	once    sync.Once
	running atomic.Int32 // calls running right now
	maxSeen atomic.Int32 // highest number of calls that ran at the same time
}

func newGatedProcessor() *gatedProcessor {
	return &gatedProcessor{
		started: make(chan string, 1000),
		release: make(chan struct{}),
		inner:   task.TextAnalyzer{},
	}
}

func (g *gatedProcessor) Process(input string) (task.Result, error) {
	n := g.running.Add(1)
	for {
		m := g.maxSeen.Load()
		if n <= m || g.maxSeen.CompareAndSwap(m, n) {
			break
		}
	}
	g.started <- input
	<-g.release
	g.running.Add(-1)
	return g.inner.Process(input)
}

// open lets every blocked and future call finish. It is safe to call more than once.
func (g *gatedProcessor) open() { g.once.Do(func() { close(g.release) }) }

// waitStarted waits until some worker has started processing a task.
func (g *gatedProcessor) waitStarted(t *testing.T) string {
	t.Helper()
	select {
	case in := <-g.started:
		return in
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting for a worker to start processing a task")
		return ""
	}
}

// newPool builds a service and a running pool. The pool is stopped automatically at
// the end of the test (a gated processor is opened first so Stop cannot hang).
func newPool(t *testing.T, proc task.Processor, workers, queueSize int) (*task.Service, *task.Pool) {
	t.Helper()
	svc := task.NewService(task.NewMemoryRepository(), proc)
	pool, err := task.NewPool(svc, workers, queueSize)
	if err != nil {
		t.Fatalf("NewPool() error: %v", err)
	}
	t.Cleanup(func() {
		if g, ok := proc.(*gatedProcessor); ok {
			g.open()
		}
		pool.Stop()
	})
	return svc, pool
}

func mustCreate(t *testing.T, svc *task.Service, input string) task.Task {
	t.Helper()
	tk, err := svc.Create(input)
	if err != nil {
		t.Fatalf("Create(%q) error: %v", input, err)
	}
	return tk
}

func mustSubmit(t *testing.T, pool *task.Pool, id int) {
	t.Helper()
	if err := pool.Submit(id); err != nil {
		t.Fatalf("Submit(%d) error: %v", id, err)
	}
}

func mustGet(t *testing.T, svc *task.Service, id int) task.Task {
	t.Helper()
	tk, err := svc.Get(id)
	if err != nil {
		t.Fatalf("Get(%d) error: %v", id, err)
	}
	return tk
}

func wantStatus(t *testing.T, svc *task.Service, id int, want task.Status) {
	t.Helper()
	if got := mustGet(t, svc, id); got.Status != want {
		t.Fatalf("task %d status = %q, want %q", id, got.Status, want)
	}
}

func TestNewPoolValidation(t *testing.T) {
	svc := task.NewService(task.NewMemoryRepository(), task.TextAnalyzer{})

	tests := []struct {
		name      string
		svc       *task.Service
		workers   int
		queueSize int
	}{
		{"nil service", nil, 2, 5},
		{"one worker", svc, 1, 5},
		{"zero workers", svc, 0, 5},
		{"negative workers", svc, -3, 5},
		{"zero queue", svc, 2, 0},
		{"negative queue", svc, 2, -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool, err := task.NewPool(tt.svc, tt.workers, tt.queueSize)
			if !errors.Is(err, task.ErrInvalidConfig) {
				t.Fatalf("NewPool() error = %v, want ErrInvalidConfig", err)
			}
			if pool != nil {
				t.Fatal("NewPool() must return a nil pool on error")
			}
		})
	}
}

func TestPoolStartup(t *testing.T) {
	svc, pool := newPool(t, task.TextAnalyzer{}, 3, 7)

	if pool.Workers() != 3 || pool.ActiveWorkers() != 3 {
		t.Fatalf("Workers() = %d, ActiveWorkers() = %d, want 3 and 3", pool.Workers(), pool.ActiveWorkers())
	}
	if pool.QueueCapacity() != 7 {
		t.Fatalf("QueueCapacity() = %d, want 7", pool.QueueCapacity())
	}

	// The started pool really processes tasks.
	tk := mustCreate(t, svc, "Hello Go world")
	mustSubmit(t, pool, tk.ID)
	pool.Stop()

	got := mustGet(t, svc, tk.ID)
	if got.Status != task.StatusCompleted || got.Result.Words != 3 {
		t.Fatalf("task after processing = %+v, want completed with 3 words", got)
	}
}

func TestSubmitDoesNotWaitForProcessing(t *testing.T) {
	gate := newGatedProcessor()
	svc, pool := newPool(t, gate, 2, 5)

	tk := mustCreate(t, svc, "one two three")
	mustSubmit(t, pool, tk.ID) // returns although the processor is blocked

	gate.waitStarted(t)
	wantStatus(t, svc, tk.ID, task.StatusProcessing)

	gate.open()
	pool.Stop()

	got := mustGet(t, svc, tk.ID)
	if got.Status != task.StatusCompleted || got.Result.Words != 3 {
		t.Fatalf("task after processing = %+v, want completed with 3 words", got)
	}
}

func TestMultipleTasksGetCorrectResults(t *testing.T) {
	const n = 20
	svc, pool := newPool(t, task.TextAnalyzer{}, 3, n)

	inputs := make(map[int]string, n)
	for i := 1; i <= n; i++ {
		input := fmt.Sprintf("task%d %s", i, strings.Repeat("go ", i))
		tk := mustCreate(t, svc, input)
		inputs[tk.ID] = input
		mustSubmit(t, pool, tk.ID)
	}
	pool.Stop()

	if got := len(svc.List()); got != n {
		t.Fatalf("List() returned %d tasks, want %d", got, n)
	}
	for id, input := range inputs {
		want, err := task.TextAnalyzer{}.Process(input)
		if err != nil {
			t.Fatalf("analyzer error: %v", err)
		}
		got := mustGet(t, svc, id)
		if got.Status != task.StatusCompleted {
			t.Errorf("task %d status = %q, want completed", id, got.Status)
		}
		if got.Input != input {
			t.Errorf("task %d input = %q, want %q", id, got.Input, input)
		}
		if got.Result != want {
			t.Errorf("task %d result = %+v, want %+v (results were mixed up)", id, got.Result, want)
		}
	}
}

func TestTwoTasksAreProcessedConcurrently(t *testing.T) {
	gate := newGatedProcessor()
	svc, pool := newPool(t, gate, 2, 5)

	a := mustCreate(t, svc, "alpha alpha")
	b := mustCreate(t, svc, "beta beta beta")
	mustSubmit(t, pool, a.ID)
	mustSubmit(t, pool, b.ID)

	// Both calls start and then block on the gate. This is only possible if two
	// different workers are inside the processor at the same time.
	started := map[string]bool{gate.waitStarted(t): true, gate.waitStarted(t): true}
	if !started["alpha alpha"] || !started["beta beta beta"] {
		t.Fatalf("both tasks must be processing at once, started: %v", started)
	}
	if got := gate.running.Load(); got != 2 {
		t.Fatalf("running = %d, want 2", got)
	}
	wantStatus(t, svc, a.ID, task.StatusProcessing)
	wantStatus(t, svc, b.ID, task.StatusProcessing)

	gate.open()
	pool.Stop()

	gotA, gotB := mustGet(t, svc, a.ID), mustGet(t, svc, b.ID)
	if gotA.Status != task.StatusCompleted || gotA.Result.MostFrequentWord != "alpha" || gotA.Result.Words != 2 {
		t.Errorf("task A = %+v", gotA)
	}
	if gotB.Status != task.StatusCompleted || gotB.Result.MostFrequentWord != "beta" || gotB.Result.Words != 3 {
		t.Errorf("task B = %+v", gotB)
	}
}

func TestConcurrencyIsLimitedByWorkerCount(t *testing.T) {
	const workers, tasks = 3, 8
	gate := newGatedProcessor()
	svc, pool := newPool(t, gate, workers, tasks)

	ids := make([]int, tasks)
	for i := range ids {
		ids[i] = mustCreate(t, svc, fmt.Sprintf("word%d word", i)).ID
		mustSubmit(t, pool, ids[i])
	}

	for i := 0; i < workers; i++ {
		gate.waitStarted(t)
	}
	// All workers are blocked inside the processor, so no other task can start.
	if n := len(gate.started); n != 0 {
		t.Fatalf("%d extra tasks started although all %d workers are busy", n, workers)
	}
	if got := gate.running.Load(); got != workers {
		t.Fatalf("running = %d, want %d", got, workers)
	}

	gate.open()
	pool.Stop()

	if got := gate.maxSeen.Load(); got != workers {
		t.Fatalf("at most %d tasks must run at once, but %d did", workers, got)
	}
	for _, id := range ids {
		wantStatus(t, svc, id, task.StatusCompleted)
	}
}

func TestTasksCanBeRetrievedWhileOthersAreProcessed(t *testing.T) {
	gate := newGatedProcessor()
	svc, pool := newPool(t, gate, 2, 2)

	var ids [4]int
	for i := range ids {
		ids[i] = mustCreate(t, svc, fmt.Sprintf("text %d", i)).ID
	}
	// Two tasks keep both workers busy, the next two wait in the queue.
	mustSubmit(t, pool, ids[0])
	mustSubmit(t, pool, ids[1])
	gate.waitStarted(t)
	gate.waitStarted(t)
	mustSubmit(t, pool, ids[2])
	mustSubmit(t, pool, ids[3])

	// Many goroutines read the tasks while the workers hold them in "processing".
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				for j, id := range ids {
					want := task.StatusProcessing
					if j >= 2 {
						want = task.StatusQueued
					}
					got, err := svc.Get(id)
					if err != nil || got.Status != want {
						t.Errorf("Get(%d) = %q, %v; want status %q", id, got.Status, err, want)
						return
					}
				}
				if n := len(svc.List()); n != len(ids) {
					t.Errorf("List() returned %d tasks, want %d", n, len(ids))
					return
				}
			}
		}()
	}
	wg.Wait()

	gate.open()
	pool.Stop()
	for _, id := range ids {
		wantStatus(t, svc, id, task.StatusCompleted)
	}
}

func TestSubmitInvalidAndDuplicateTasks(t *testing.T) {
	t.Run("task that does not exist", func(t *testing.T) {
		_, pool := newPool(t, task.TextAnalyzer{}, 2, 5)
		if err := pool.Submit(999); !errors.Is(err, task.ErrNotFound) {
			t.Fatalf("Submit() error = %v, want ErrNotFound", err)
		}
	})

	t.Run("queued and processing tasks", func(t *testing.T) {
		gate := newGatedProcessor()
		svc, pool := newPool(t, gate, 2, 5)

		a := mustCreate(t, svc, "a")
		b := mustCreate(t, svc, "b")
		c := mustCreate(t, svc, "c")
		mustSubmit(t, pool, a.ID)
		mustSubmit(t, pool, b.ID)
		gate.waitStarted(t)
		gate.waitStarted(t)
		mustSubmit(t, pool, c.ID) // both workers are busy, so c waits in the queue

		for name, id := range map[string]int{"processing": a.ID, "queued": c.ID} {
			if err := pool.Submit(id); !errors.Is(err, task.ErrInvalidTransition) {
				t.Errorf("duplicate Submit() of a %s task: error = %v, want ErrInvalidTransition", name, err)
			}
		}
		wantStatus(t, svc, a.ID, task.StatusProcessing)
		wantStatus(t, svc, c.ID, task.StatusQueued)
		if got := pool.QueueLen(); got != 1 {
			t.Fatalf("QueueLen() = %d, want 1 (a duplicate must not be queued twice)", got)
		}

		gate.open()
		pool.Stop()
		for _, id := range []int{a.ID, b.ID, c.ID} {
			wantStatus(t, svc, id, task.StatusCompleted)
		}
	})

	t.Run("completed task", func(t *testing.T) {
		svc, pool := newPool(t, task.TextAnalyzer{}, 2, 5)
		tk := mustCreate(t, svc, "done already")
		if _, err := svc.Process(tk.ID); err != nil {
			t.Fatalf("Process() error: %v", err)
		}
		if err := pool.Submit(tk.ID); !errors.Is(err, task.ErrInvalidTransition) {
			t.Fatalf("Submit() error = %v, want ErrInvalidTransition", err)
		}
		if got := mustGet(t, svc, tk.ID); got.Status != task.StatusCompleted || got.Result.Words != 2 {
			t.Fatalf("a rejected submission must not change the task: %+v", got)
		}
	})

	t.Run("failed task", func(t *testing.T) {
		svc, pool := newPool(t, failingProcessor{}, 2, 5)
		tk := mustCreate(t, svc, "will fail")
		if _, err := svc.Process(tk.ID); err == nil {
			t.Fatal("Process() must fail")
		}
		if err := pool.Submit(tk.ID); !errors.Is(err, task.ErrInvalidTransition) {
			t.Fatalf("Submit() error = %v, want ErrInvalidTransition", err)
		}
		wantStatus(t, svc, tk.ID, task.StatusFailed)
	})
}

func TestSynchronousProcessRejectsQueuedTask(t *testing.T) {
	gate := newGatedProcessor()
	svc, pool := newPool(t, gate, 2, 5)

	a := mustCreate(t, svc, "a")
	b := mustCreate(t, svc, "b")
	c := mustCreate(t, svc, "c")
	mustSubmit(t, pool, a.ID)
	mustSubmit(t, pool, b.ID)
	gate.waitStarted(t)
	gate.waitStarted(t)
	mustSubmit(t, pool, c.ID) // waits in the queue

	if _, err := svc.Process(c.ID); !errors.Is(err, task.ErrInvalidTransition) {
		t.Fatalf("Process() of a queued task: error = %v, want ErrInvalidTransition", err)
	}
	wantStatus(t, svc, c.ID, task.StatusQueued)
}

func TestFullQueueRejectsSubmission(t *testing.T) {
	gate := newGatedProcessor()
	svc, pool := newPool(t, gate, 2, 2)

	var ids [5]int
	for i := range ids {
		ids[i] = mustCreate(t, svc, fmt.Sprintf("task number %d", i)).ID
	}

	// Two tasks occupy both workers, two more fill the queue (capacity 2).
	mustSubmit(t, pool, ids[0])
	mustSubmit(t, pool, ids[1])
	gate.waitStarted(t)
	gate.waitStarted(t)
	mustSubmit(t, pool, ids[2])
	mustSubmit(t, pool, ids[3])
	if got := pool.QueueLen(); got != 2 {
		t.Fatalf("QueueLen() = %d, want 2", got)
	}

	// The fifth task does not fit.
	if err := pool.Submit(ids[4]); !errors.Is(err, task.ErrQueueFull) {
		t.Fatalf("Submit() error = %v, want ErrQueueFull", err)
	}
	// The rejected task is still a valid pending task, not "queued" or "processing".
	rejected := mustGet(t, svc, ids[4])
	if rejected.Status != task.StatusPending || rejected.Result != (task.Result{}) {
		t.Fatalf("rejected task = %+v, want an untouched pending task", rejected)
	}
	if got := pool.QueueLen(); got != 2 {
		t.Fatalf("QueueLen() = %d after a rejected submission, want 2", got)
	}

	gate.open()
	pool.Stop()

	for _, id := range ids[:4] {
		wantStatus(t, svc, id, task.StatusCompleted)
	}
	wantStatus(t, svc, ids[4], task.StatusPending)

	// The rejected task is still usable: it can be processed synchronously.
	done, err := svc.Process(ids[4])
	if err != nil || done.Status != task.StatusCompleted || done.Result.Words != 3 {
		t.Fatalf("Process() of the rejected task = %+v, %v; want completed with 3 words", done, err)
	}
}

func TestFailedProcessingIsNotMarkedCompleted(t *testing.T) {
	svc, pool := newPool(t, failingProcessor{}, 2, 5)

	tk := mustCreate(t, svc, "anything")
	mustSubmit(t, pool, tk.ID)
	pool.Stop()

	got := mustGet(t, svc, tk.ID)
	if got.Status != task.StatusFailed || got.Error != "boom" {
		t.Fatalf("task = %+v, want failed with error %q", got, "boom")
	}
	if got.Result != (task.Result{}) {
		t.Fatalf("a failed task must not have a result: %+v", got.Result)
	}
}

func TestConcurrentAccessToSharedTasks(t *testing.T) {
	const goroutines, perGoroutine = 8, 25
	svc, pool := newPool(t, task.TextAnalyzer{}, 4, goroutines*perGoroutine)

	var (
		mu    sync.Mutex
		words = make(map[int]int) // task ID -> number of words in its input
		wg    sync.WaitGroup
	)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				n := (g+i)%5 + 1
				tk, err := svc.Create(strings.Repeat("go ", n))
				if err != nil {
					t.Errorf("Create() error: %v", err)
					return
				}
				mu.Lock()
				_, duplicate := words[tk.ID]
				words[tk.ID] = n
				mu.Unlock()
				if duplicate {
					t.Errorf("task ID %d was assigned twice", tk.ID)
				}

				if err := pool.Submit(tk.ID); err != nil {
					t.Errorf("Submit(%d) error: %v", tk.ID, err)
				}
				// Read while other goroutines create tasks and workers update them.
				if _, err := svc.Get(tk.ID); err != nil {
					t.Errorf("Get(%d) error: %v", tk.ID, err)
				}
				svc.List()
			}
		}()
	}
	wg.Wait()
	pool.Stop()

	if got := len(svc.List()); got != goroutines*perGoroutine {
		t.Fatalf("List() returned %d tasks, want %d", got, goroutines*perGoroutine)
	}
	for id, n := range words {
		got := mustGet(t, svc, id)
		if got.Status != task.StatusCompleted || got.Result.Words != n {
			t.Errorf("task %d = %+v, want completed with %d words", id, got, n)
		}
	}
}

func TestStopTerminatesAllWorkers(t *testing.T) {
	_, pool := newPool(t, task.TextAnalyzer{}, 3, 5)
	if got := pool.ActiveWorkers(); got != 3 {
		t.Fatalf("ActiveWorkers() = %d, want 3", got)
	}

	pool.Stop()
	if got := pool.ActiveWorkers(); got != 0 {
		t.Fatalf("ActiveWorkers() = %d after Stop, want 0 (Stop must wait for the workers)", got)
	}
}

func TestStopIsSafeToCallRepeatedlyAndConcurrently(t *testing.T) {
	_, pool := newPool(t, task.TextAnalyzer{}, 2, 5)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pool.Stop()
		}()
	}
	wg.Wait()
	pool.Stop() // one more call after everything has stopped

	if got := pool.ActiveWorkers(); got != 0 {
		t.Fatalf("ActiveWorkers() = %d, want 0", got)
	}
}

func TestSubmitAfterStopIsRejected(t *testing.T) {
	svc, pool := newPool(t, task.TextAnalyzer{}, 2, 5)
	tk := mustCreate(t, svc, "too late")

	pool.Stop()

	if err := pool.Submit(tk.ID); !errors.Is(err, task.ErrPoolStopped) {
		t.Fatalf("Submit() after Stop: error = %v, want ErrPoolStopped", err)
	}
	wantStatus(t, svc, tk.ID, task.StatusPending)
}

func TestStopFinishesAcceptedTasks(t *testing.T) {
	gate := newGatedProcessor()
	svc, pool := newPool(t, gate, 2, 5)

	var ids [5]int
	for i := range ids {
		ids[i] = mustCreate(t, svc, fmt.Sprintf("accepted %d", i)).ID
	}
	mustSubmit(t, pool, ids[0])
	mustSubmit(t, pool, ids[1])
	gate.waitStarted(t)
	gate.waitStarted(t)
	for _, id := range ids[2:] { // three tasks wait in the queue
		mustSubmit(t, pool, id)
	}

	stopped := make(chan struct{})
	go func() {
		pool.Stop()
		close(stopped)
	}()

	// Stop must not return while accepted tasks are still unfinished.
	select {
	case <-stopped:
		t.Fatal("Stop() returned before the accepted tasks were processed")
	default:
	}

	gate.open()
	select {
	case <-stopped:
	case <-time.After(waitTimeout):
		t.Fatal("Stop() did not return after the tasks could finish")
	}

	for _, id := range ids {
		got := mustGet(t, svc, id)
		if got.Status != task.StatusCompleted || got.Result.Words != 2 {
			t.Errorf("accepted task %d = %+v, want completed with 2 words (task was lost)", id, got)
		}
	}
}

func TestSubmitRacingWithStopNeverLosesAcceptedTasks(t *testing.T) {
	for round := 0; round < 20; round++ {
		const tasks = 60
		svc, pool := newPool(t, task.TextAnalyzer{}, 3, 8)

		ids := make([]int, tasks)
		for i := range ids {
			ids[i] = mustCreate(t, svc, fmt.Sprintf("round %d task %d", round, i)).ID
		}

		var (
			start    = make(chan struct{})
			wg       sync.WaitGroup
			mu       sync.Mutex
			accepted = make(map[int]bool)
		)
		for _, id := range ids {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				err := pool.Submit(id)
				switch {
				case err == nil:
					mu.Lock()
					accepted[id] = true
					mu.Unlock()
				case errors.Is(err, task.ErrPoolStopped), errors.Is(err, task.ErrQueueFull):
					// allowed outcomes
				default:
					t.Errorf("Submit(%d) unexpected error: %v", id, err)
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			pool.Stop()
		}()

		close(start) // submissions and Stop begin at the same moment
		wg.Wait()
		pool.Stop() // make sure everything has finished

		for _, id := range ids {
			got := mustGet(t, svc, id)
			if accepted[id] {
				if got.Status != task.StatusCompleted || got.Result.Words != 4 {
					t.Fatalf("round %d: accepted task %d = %+v, want completed (task was lost)", round, id, got)
				}
			} else if got.Status != task.StatusPending {
				t.Fatalf("round %d: rejected task %d has status %q, want pending", round, id, got.Status)
			}
		}
	}
}

func TestRepositoryModifyIsAtomic(t *testing.T) {
	repo := task.NewMemoryRepository()
	created, err := repo.Create("claim me")
	if err != nil {
		t.Fatalf("Create() error: %v", err)
	}

	// Many goroutines try to move the same task to "processing";
	// exactly one of them may succeed.
	var (
		wg   sync.WaitGroup
		wins atomic.Int32
	)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := repo.Modify(created.ID, func(tk *task.Task) error { return tk.Start() })
			switch {
			case err == nil:
				wins.Add(1)
			case !errors.Is(err, task.ErrInvalidTransition):
				t.Errorf("Modify() unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	if got := wins.Load(); got != 1 {
		t.Fatalf("%d goroutines started the same task, want exactly 1", got)
	}
	if _, err := repo.Modify(12345, func(*task.Task) error { return nil }); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("Modify() of a missing task: error = %v, want ErrNotFound", err)
	}
}

func TestQueuedStatusTransitions(t *testing.T) {
	tests := []struct {
		from, to task.Status
		want     bool
	}{
		{task.StatusPending, task.StatusQueued, true},
		{task.StatusQueued, task.StatusProcessing, true},
		{task.StatusQueued, task.StatusPending, true}, // rollback when the queue is full
		{task.StatusQueued, task.StatusCompleted, false},
		{task.StatusQueued, task.StatusFailed, false},
		{task.StatusProcessing, task.StatusQueued, false},
		{task.StatusCompleted, task.StatusQueued, false},
		{task.StatusFailed, task.StatusQueued, false},
	}
	for _, tt := range tests {
		name := string(tt.from) + "->" + string(tt.to)
		t.Run(name, func(t *testing.T) {
			if got := tt.from.CanTransitionTo(tt.to); got != tt.want {
				t.Fatalf("CanTransitionTo() = %v, want %v", got, tt.want)
			}
		})
	}
}
