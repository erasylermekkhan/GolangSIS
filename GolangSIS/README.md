# SIS Project — Checkpoint 2 (Concurrent Processing)

Individual project for the course *Golang Application Development* (KBTU, Fall 2026).

Checkpoint 2 extends the Checkpoint 1 application with **concurrent task processing**:
tasks are submitted to a bounded queue and processed by a pool of worker goroutines.
All Checkpoint 1 functionality (creation, validation, synchronous `Process`, tests) is preserved.

## What the project does

SIS is an in-memory Go application built around the idea of a **task**.
In this project a task is a **text-analysis request**:

- **Input** — a piece of text, e.g. `"Hello Go world"`
- **Processing** — the text is analyzed
- **Result** — statistics about the text

Example for `"Hello Go world"`:

| Field               | Value |
|---------------------|-------|
| Words               | 3     |
| Unique words        | 3     |
| Characters (runes)  | 14    |
| Lines               | 1     |
| Longest word        | hello |
| Most frequent word  | go (1 time) |

Words are compared case-insensitively and punctuation around them is ignored
(`"Go, go!"` is two occurrences of `go`). Characters are counted as runes, so Unicode
text such as `"Привет"` is counted correctly.

## Input validation

A task is rejected (an error is returned, nothing is stored) when the text is:

- empty or contains only whitespace → `ErrEmptyInput`
- not valid UTF-8 → `ErrInvalidInput`
- longer than 100 000 bytes → `ErrInputTooLong`

## How tasks are created and submitted

```go
svc := task.NewService(task.NewMemoryRepository(), task.TextAnalyzer{})
pool, _ := task.NewPool(svc, task.DefaultWorkers, task.DefaultQueueSize)

t, _ := svc.Create("Hello Go world") // validated, stored as Pending
err := pool.Submit(t.ID)             // returns immediately; a worker processes it later
// ...
got, _ := svc.Get(t.ID)              // can be called at any time, also while processing
pool.Stop()                          // no new tasks; finish accepted ones; wait for workers
```

- `Service.Create` creates a task (state `pending`).
- `Pool.Submit(id)` accepts an existing pending task for asynchronous processing
  and **does not wait** for the result.
- `Service.Process(id)` from Checkpoint 1 still works: it processes a pending task
  synchronously in the calling goroutine.

## Concurrency architecture

```
                         Pool.Submit(id)
 svc.Create ──► Pending ───────┐   (Pending -> Queued, atomically)
                               ▼
                    ┌──────────────────────┐
                    │  queue: chan int      │   bounded, capacity 10
                    │  (task IDs)           │
                    └──────────┬───────────┘
                 ┌─────────────┼─────────────┐
                 ▼             ▼             ▼
             Worker 1      Worker 2      Worker 3        3 goroutines
                 │             │             │
                 └─────────────┼─────────────┘
                               ▼
              Repository (map[int]Task + sync.RWMutex)
              Queued -> Processing -> Completed / Failed
```

### Worker pool

- **Workers:** 3 (`task.DefaultWorkers`). The minimum allowed by `NewPool` is 2
  (`task.MinWorkers`); a smaller number returns `ErrInvalidConfig`.
- Workers are started once in `NewPool` and live until `Stop`. Each worker runs
  `for id := range queue { ... }`, so it takes the next task as soon as it is free
  (workers are reused, not created per task).
- The number of goroutines never grows with the number of tasks.
- The order in which tasks finish is **not** guaranteed and nothing depends on it.

### Bounded queue

- The queue is a buffered channel `chan int` of task IDs with capacity **10**
  (`task.DefaultQueueSize`).
- **When the queue is full, `Submit` does not block: it returns `ErrQueueFull`.**
  The task is rolled back from `queued` to `pending`, so it stays a valid task and can
  be submitted again later (or processed synchronously with `Service.Process`).
- Not blocking also means a caller can never hang forever on a stopped pool.

### Task lifecycle

```
             Submit()              worker takes it         Complete(result)
 Pending ───────────────► Queued ─────────────────► Processing ─────────────► Completed
    │  ▲                     │                          │
    │  └─────────────────────┘                          │ Fail(reason)
    │     queue is full (rollback)                      ▼
    │                                                Failed
    │  Process()  (synchronous, Checkpoint 1)
    └──────────────────────────────────────────────► Processing
```

| From         | Allowed transitions                  |
|--------------|--------------------------------------|
| `pending`    | `queued`, `processing` (sync)        |
| `queued`     | `processing`, `pending` (rollback)   |
| `processing` | `completed`, `failed`                |
| `completed`  | none (terminal)                      |
| `failed`     | none (terminal)                      |

Any other transition returns `ErrInvalidTransition` and leaves the stored task unchanged.
For example, submitting a task that is already queued, processing, completed or failed
returns `ErrInvalidTransition`. If the processor returns an error the task becomes
`failed` (with the error message) and is never marked completed. Completed and failed
tasks cannot be reprocessed.

### How shared data is synchronized

| Shared data                             | Protected by                                   |
|-----------------------------------------|------------------------------------------------|
| task map and ID counter (`MemoryRepository`) | `sync.RWMutex` (`Get`/`List` read-lock; `Create`/`Update`/`Modify` lock) |
| fields of a stored task (status, result)| the same mutex — tasks are stored **by value**, no pointer into the map ever leaves the repository |
| `closed` flag and closing of the queue  | `sync.RWMutex` in `Pool`                       |
| list of running workers                 | `sync.WaitGroup` (+ `atomic.Int32` counter for `ActiveWorkers`) |

Key points:

- **Atomic state changes.** `Repository.Modify(id, fn)` reads the task, applies `fn` and
  writes it back under one lock. `Submit` uses it for `Pending -> Queued` and a worker
  uses it for `Queued -> Processing`. Because the check and the change cannot be
  separated, a task can never be queued twice or processed by two workers at once.
- **No lock during processing.** The text analysis runs *outside* any lock; the lock is
  taken only for the short state changes, so workers really run in parallel and
  `Get`/`List` are never blocked by a long task.
- **Copies.** The repository returns copies of `Task`, so a caller cannot change stored
  data without the lock, and results of different tasks cannot be mixed up.
- **No deadlocks.** Lock order is always `Pool.mu` → `Repository.mu`; workers only take
  `Repository.mu`, and `Submit` never blocks while holding a lock (non-blocking send).

### How workers are stopped

`Pool.Stop()`:

1. takes the write lock, sets `closed = true` and closes the queue channel
   (only `Stop` ever closes it, and only once);
2. releases the lock and waits on the `WaitGroup`.

Because `Submit` holds the **read** lock during its whole check-and-send, `Stop` cannot
close the channel in the middle of a send, so a "send on closed channel" panic is
impossible. After the queue is closed, workers finish every task still in the queue
(`range` over a closed channel drains it), then exit. `Stop` returns only when all
workers have terminated, so **accepted tasks are never lost**.

- `Submit` after `Stop` returns `ErrPoolStopped` and does not change the task.
- Calling `Stop` several times (also concurrently) is safe: later calls are no-ops that
  wait for the workers to finish.

## Project structure

```
.
├── go.mod
├── cmd/sis/main.go               # demo program (worker pool)
└── internal/task/
    ├── task.go                   # Task, Status, Result, validation, lifecycle, errors
    ├── analyzer.go               # Processor interface + TextAnalyzer (business logic)
    ├── repository.go             # Repository interface + concurrency-safe in-memory implementation
    ├── service.go                # Service: Create / Get / List / Process (sync) and worker-side processing
    ├── pool.go                   # Pool: bounded queue, workers, Submit, Stop
    ├── task_test.go              # validation and state-transition tests (Checkpoint 1)
    ├── analyzer_test.go          # table-driven tests of the analysis logic (Checkpoint 1)
    ├── service_test.go           # service, errors, multiple independent tasks (Checkpoint 1)
    └── pool_test.go              # concurrency tests (Checkpoint 2)
```

## Design decisions

- **Interfaces:** `Processor` (how a task is processed) and `Repository` (where tasks are
  stored). Tests use a *gated* fake processor that blocks on a channel, which lets them
  prove that tasks overlap in time without relying on `time.Sleep`.
- **Value vs pointer semantics:** `Status` has value receivers (small immutable value).
  `Task` lifecycle methods have pointer receivers because they modify the task.
  The repository stores and returns `Task` copies.
- **Errors:** expected errors are sentinel values (`ErrQueueFull`, `ErrPoolStopped`,
  `ErrInvalidTransition`, ...) wrapped with `fmt.Errorf("...: %w", err)` and checked
  with `errors.Is`. No `panic`.
- HTTP, context cancellation and application-level graceful shutdown are intentionally
  **not** implemented yet (Checkpoint 3).

## Tests

`pool_test.go` covers: pool startup and validation, asynchronous submission,
processing many tasks with correct results, two tasks processed at the same time,
concurrency limited by the number of workers, reading tasks while they are processed,
duplicate and invalid submissions, full queue, failed processing, concurrent access to
shared tasks, worker termination, repeated/concurrent `Stop`, rejection after `Stop`,
accepted tasks finished on `Stop`, `Submit` racing with `Stop`, and atomicity of
`Repository.Modify`. Tests coordinate goroutines with channels and `sync.WaitGroup`;
the only timeout (5 s) is a safety net so that a broken implementation fails instead of hanging.

## How to run

Requires Go 1.27.

```bash
# run the demo
go run ./cmd/sis

# run the tests
go test ./...

# run the tests with the race detector
go test -race ./...

# checks required before submission
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```
