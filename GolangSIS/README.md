# SIS Project — Checkpoint 3 (Application Integration)

Individual project for the course *Golang Application Development* (KBTU, Fall 2026).

Checkpoint 3 puts an **HTTP API** (`net/http`) in front of the concurrent task-processing
application from Checkpoint 2 and adds **context-based cancellation and timeouts** and a
**graceful shutdown** of the HTTP server and the worker pool.
All Checkpoint 1 and 2 functionality (validation, synchronous `Process`, worker pool,
bounded queue, tests) is preserved: the HTTP layer uses the same `Service` and `Pool`.

## Quick start

Requires Go 1.27 (the router uses method/path patterns from Go 1.22+).

```bash
cd GolangSIS                 # the Go module lives in this folder
go build -o sis ./cmd/sis    # build (on Windows: -o sis.exe)
./sis                        # or: go run ./cmd/sis
```

Flags (all optional):

| Flag                | Default | Meaning                                             |
|---------------------|---------|-----------------------------------------------------|
| `-addr`             | `:8080` | HTTP listen address                                 |
| `-workers`          | `3`     | number of worker goroutines (minimum 2)             |
| `-queue`            | `10`    | capacity of the bounded task queue                  |
| `-task-timeout`     | `5s`    | max processing time of one task (`0` = no limit)    |
| `-shutdown-timeout` | `10s`   | max time for the whole graceful shutdown            |

Stop the server with **Ctrl+C** (SIGINT) or SIGTERM — this starts the graceful shutdown.

## HTTP API

All request and response bodies are JSON (`Content-Type: application/json`).
Errors always have the form `{"error": "message"}`.

| Method | Path          | Description                                   | Success |
|--------|---------------|-----------------------------------------------|---------|
| POST   | `/tasks`      | create a task and submit it to the worker pool | `202`  |
| GET    | `/tasks/{id}` | current state of a task and its result         | `200`  |
| GET    | `/tasks`      | list of all tasks                              | `200`  |
| GET    | `/health`     | liveness check                                 | `200`  |

### POST /tasks — create a task

```bash
curl -i -X POST http://localhost:8080/tasks \
     -H "Content-Type: application/json" \
     -d '{"text": "Go is simple. Go is fast. Go is fun!"}'
```

```http
HTTP/1.1 202 Accepted
Content-Type: application/json
Location: /tasks/1

{"id":1,"status":"queued","created_at":"2026-12-06T18:20:56.51+05:00","updated_at":"2026-12-06T18:20:56.51+05:00"}
```

The response is sent **immediately**; the task is processed later by a worker.
`status` is usually `queued` (it can already be `processing`/`completed` if a worker was fast).

| Situation                                                        | Status |
|------------------------------------------------------------------|--------|
| task accepted                                                    | `202 Accepted` |
| malformed JSON, empty body, several JSON values, wrong field type, unknown field | `400 Bad Request` |
| invalid text: empty / whitespace only / invalid UTF-8 / longer than 100 000 bytes | `400 Bad Request` |
| `Content-Type` is not `application/json`                         | `415 Unsupported Media Type` |
| request body larger than ~200 KB                                 | `413 Request Entity Too Large` |
| task queue is full (with `Retry-After: 1` header)                | `503 Service Unavailable` |
| server is shutting down                                          | `503 Service Unavailable` |
| wrong method, e.g. `DELETE /tasks`                               | `405 Method Not Allowed` |

```bash
curl -s -X POST localhost:8080/tasks -H "Content-Type: application/json" -d '{"text": "   "}'
# 400 {"error":"create task: task input is empty or contains only whitespace"}
curl -s -X POST localhost:8080/tasks -H "Content-Type: application/json" -d '{"text": '
# 400 {"error":"malformed JSON"}
```

### GET /tasks/{id} — get a task

```bash
curl -s http://localhost:8080/tasks/1
```

```json
{
  "id": 1,
  "status": "completed",
  "text": "Go is simple. Go is fast. Go is fun!",
  "result": {
    "words": 9,
    "unique_words": 5,
    "characters": 36,
    "lines": 1,
    "longest_word": "simple",
    "most_frequent_word": "go",
    "most_frequent_count": 3
  },
  "created_at": "2026-12-06T18:20:56.51+05:00",
  "updated_at": "2026-12-06T18:20:56.52+05:00"
}
```

- `result` is present only when `status` is `completed`.
- A failed task has `"status": "failed"` and an `"error"` field, e.g.
  `"error": "context deadline exceeded"` when the task timeout expired.
- `404 Not Found` — no task with this id: `{"error":"task 99 not found"}`.
- `400 Bad Request` — the id is not a positive integer (`/tasks/abc`).

### GET /tasks — list tasks

Returns an array of tasks (same fields as above, without `text`), ordered by id.

## How the HTTP API works with the worker pool

```
 client ──POST /tasks──► handler ──► Service.Create  (validate, store as Pending)
                            │
                            └──────► Pool.Submit(id) (Pending -> Queued, non-blocking send to queue)
                            │             │ ErrQueueFull / ErrPoolStopped -> task removed, 503
                            ◄─── 202 {"id":..,"status":"queued"}
                                          │
                                   queue (chan int, bounded)
                                          ▼
                            worker goroutines (fixed number)
                            ctx = child of pool ctx + WithTimeout(task timeout)
                            Service.processQueued(ctx, id): Queued -> Processing -> Completed/Failed
                                          │
 client ──GET /tasks/{id}──► handler ──► Service.Get (read-locked copy from the repository)
```

- Handlers **never process tasks**: `POST /tasks` only creates the task and calls
  `Pool.Submit`, which puts the task id into the bounded queue and returns at once.
- If the queue is full, `Submit` returns `ErrQueueFull` without blocking; the handler
  deletes the just-created task (nobody has seen its id yet) and answers `503` with
  `Retry-After`. So the client never waits and no orphan `pending` task is left.
- Concurrent requests are safe: the `http.Server` runs each request in its own goroutine,
  and all shared data is in the `Repository` (mutex) and the `Pool` (channel + RWMutex).
  `GET` returns copies of tasks, so readers never race with workers.

## Cancellation and timeouts

| What                     | Context                                       | Effect |
|--------------------------|-----------------------------------------------|--------|
| processing of one task   | `context.WithTimeout(poolCtx, taskTimeout)` per task (`-task-timeout`) | when it expires the task becomes **failed** with `context deadline exceeded` |
| forced shutdown          | `poolCtx` is canceled when the shutdown deadline expires | running tasks are interrupted, queued tasks are failed with `context canceled` without being processed |
| whole graceful shutdown  | `context.WithTimeout(context.Background(), shutdownTimeout)` | limits `http.Server.Shutdown` + `Pool.Shutdown` |
| process signals          | `signal.NotifyContext(SIGINT, SIGTERM)`        | starts the shutdown |
| HTTP server              | `ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`, `IdleTimeout` | protect against slow clients |

Details:

- `TextAnalyzer` implements the optional `ContextProcessor` interface
  (`ProcessContext(ctx, input)`), which checks `ctx.Err()` before starting and every
  1024 words. `Service.ProcessContext(ctx, id)` is the context-aware version of the
  Checkpoint 1 `Process(id)` (which now calls it with `context.Background()`).
- **A canceled or timed-out task is never marked completed.** `Service.run` checks
  `ctx.Err()` before calling the processor (an already canceled task is not processed at
  all) and again after it returns: even a processor that ignores the context cannot turn
  a late result into `completed` — the task becomes `failed` with the context error.
  The `Processing -> Failed` transition goes through the same atomic `Repository.Modify`,
  so no task is left in `queued`/`processing`.
- **The HTTP request context does not cancel accepted tasks.** Task contexts are
  children of the pool's own context (created from `context.Background()` in `NewPool`),
  never of `r.Context()`. A client that disconnects after `202` does not affect its task.
- **No goroutine leaks:** every `WithTimeout` / `WithCancel` has a `defer cancel()`;
  workers are the only goroutines that process tasks and they always exit when the queue
  is closed.

## Graceful shutdown

On Ctrl+C / SIGTERM, `app.Run`:

1. creates a shutdown context with `-shutdown-timeout` (default 10 s);
2. calls `http.Server.Shutdown(ctx)`: the listener is closed (no new connections),
   requests in progress are finished, idle connections are closed;
3. calls `Pool.Shutdown(ctx)`:
   - closes the queue under the write lock → every later `Submit` returns
     `ErrPoolStopped` (and an HTTP request that is still running gets `503`);
   - workers keep processing **all accepted tasks** (the running ones and those still in
     the queue — `range` over a closed channel drains it) and then exit;
   - it waits on `Done()` (closed after `WaitGroup.Wait()`) **or** on the deadline;
4. returns `nil` when everything finished in time.

If the deadline expires, `Pool.Shutdown` cancels the pool context: running tasks are
interrupted and the remaining queued tasks are marked `failed` (`context canceled`)
quickly, so workers exit soon after. `Run` returns an error wrapping
`task.ErrShutdownTimeout`, which `main` prints, and the process exits with code 1.

No races, deadlocks or channel panics: only `closeQueue` closes the queue, exactly once,
under the write lock that `Submit` holds as a read lock during its send. `Stop` and
`Shutdown` can be called several times and together.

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
├── cmd/sis/main.go               # entry point: flags, signals, runs the app
├── internal/app/
│   ├── app.go                    # wiring (repo, service, pool, http.Server) + graceful shutdown
│   └── app_test.go               # end-to-end tests: real server, shutdown, shutdown timeout
├── internal/api/
│   ├── api.go                    # HTTP handlers (net/http), JSON, status codes
│   └── api_test.go               # HTTP tests (httptest)
└── internal/task/
    ├── task.go                   # Task, Status, Result, validation, lifecycle, errors
    ├── analyzer.go               # Processor interface + TextAnalyzer (business logic)
    ├── repository.go             # Repository interface + concurrency-safe in-memory implementation
    ├── service.go                # Service: Create / Get / List / Process (sync) and worker-side processing
    ├── pool.go                   # Pool: bounded queue, workers, Submit, Stop, Shutdown(ctx), task timeout
    ├── task_test.go              # validation and state-transition tests (Checkpoint 1)
    ├── analyzer_test.go          # table-driven tests of the analysis logic (Checkpoint 1)
    ├── service_test.go           # service, errors, multiple independent tasks (Checkpoint 1)
    ├── pool_test.go              # concurrency tests (Checkpoint 2)
    └── context_test.go           # cancellation, timeouts, Shutdown (Checkpoint 3)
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
- **Optional `ContextProcessor` interface** instead of changing `Processor`: the
  Checkpoint 1/2 processors and tests keep working, and the service uses the context
  when the processor supports it.
- **Pool options** (`NewPool(svc, workers, queue, WithTaskTimeout(d))`) keep the old
  `NewPool` calls valid.
- **Strict JSON decoding:** `DisallowUnknownFields`, exactly one JSON value,
  `http.MaxBytesReader` for the size limit.

## Tests

```bash
cd GolangSIS
go test ./...            # all tests
go test -race ./...      # all tests with the race detector
go test -v ./internal/api/   # only the HTTP tests, verbose

# checks required before submission
gofmt -l .               # must print nothing
go vet ./...
go test ./...
go test -race ./...
```

| File | What is tested |
|------|----------------|
| `task_test.go`, `analyzer_test.go`, `service_test.go` | Checkpoint 1: validation, transitions, analysis, service |
| `pool_test.go` | Checkpoint 2: worker pool, bounded queue, `Stop`, races |
| `context_test.go` | task timeout → failed; cancellation of `ProcessContext`; late result discarded; already canceled ctx; `Shutdown` finishes accepted tasks; `Shutdown` deadline cancels tasks and workers still exit; `Submit` rejected once shutdown begins |
| `api_test.go` | `POST` → 202 + body + `Location`; invalid input / malformed JSON / 413 / 415; `GET` existing task with result; 404 / 400 for ids; 405; asynchronous processing through the pool; 50 concurrent clients over a real `httptest.Server`; full queue → 503; request context cancellation does not cancel the task; task timeout visible via HTTP; `POST` after shutdown → 503 |
| `app_test.go` | whole app on a real port: graceful shutdown finishes accepted tasks, workers exit, server stops accepting; shutdown timeout is reported and tasks are canceled |

Tests synchronize with channels (a *gated* fake processor that reports when a task has
started and blocks until the test opens the gate), `WaitGroup`, `Pool.Stop()` /
`Pool.Done()` — not with `time.Sleep`. The 5 s timeouts in tests are only safety nets
so that a broken implementation fails instead of hanging.
