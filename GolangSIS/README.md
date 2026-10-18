# SIS Project — Checkpoint 1 (Core Go)

Individual project for the course *Golang Application Development* (KBTU, Fall 2026).

## What the project does

SIS is a small synchronous, in-memory Go application built around the idea of a **task**.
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

## Task lifecycle

```
            Start()               Complete(result)
 Pending ─────────────► Processing ───────────────► Completed
                            │
                            │ Fail(reason)
                            ▼
                         Failed
```

| From         | Allowed transitions      |
|--------------|--------------------------|
| `pending`    | `processing`             |
| `processing` | `completed`, `failed`    |
| `completed`  | none (terminal)          |
| `failed`     | none (terminal)          |

Any other transition (for example processing an already completed task a second time)
returns `ErrInvalidTransition` and leaves the stored task unchanged.
While a task is being processed, its stored status is `processing`; after the processor
finishes it becomes `completed` (with the result) or `failed` (with the error message).

## Project structure

```
.
├── cmd/sis/main.go               # small demo program
└── internal/task/
    ├── task.go                   # Task, Status, Result, validation, lifecycle, errors
    ├── analyzer.go               # Processor interface + TextAnalyzer (business logic)
    ├── repository.go             # Repository interface + in-memory implementation
    ├── service.go                # Service: Create / Get / List / Process
    ├── task_test.go              # validation and state-transition tests
    ├── analyzer_test.go          # table-driven tests of the analysis logic
    └── service_test.go           # service, errors, multiple independent tasks
```

## Design decisions

- **Interfaces:** `Processor` (how a task is processed) and `Repository` (where tasks are
  stored). The `Service` depends on the interfaces, so the logic can be swapped or faked
  in tests (a failing processor is used to test the `failed` state) and the storage can be
  replaced in later checkpoints.
- **Value vs pointer semantics:** `Status` has value receivers (small immutable value).
  `Task` lifecycle methods (`Start`, `Complete`, `Fail`) have pointer receivers because
  they modify the task. The repository stores and returns `Task` **copies**, so changing a
  returned task never silently changes the stored one.
- **Storage:** a `map[int]Task` plus a counter for unique integer IDs; `List` returns
  tasks sorted by ID.
- **Errors:** expected errors are sentinel values (`ErrNotFound`, `ErrEmptyInput`, ...)
  wrapped with `fmt.Errorf("...: %w", err)` and checked with `errors.Is`. No `panic`.
- Concurrency and HTTP are intentionally **not** implemented yet (later checkpoints).

## How to run

Requires Go 1.27.

```bash
# run the demo
go run ./cmd/sis

# run the tests
go test ./...

# checks required before submission
gofmt -l .
go vet ./...
go test ./...
```
