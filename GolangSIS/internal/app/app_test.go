package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"golangsis/internal/api"
	"golangsis/internal/app"
	"golangsis/internal/task"
)

const waitTimeout = 5 * time.Second

// gatedProcessor blocks until the gate is opened or its context is canceled.
type gatedProcessor struct {
	started chan string
	release chan struct{}
	once    sync.Once
}

func newGated() *gatedProcessor {
	return &gatedProcessor{started: make(chan string, 100), release: make(chan struct{})}
}

func (g *gatedProcessor) Process(input string) (task.Result, error) {
	return g.ProcessContext(context.Background(), input)
}

func (g *gatedProcessor) ProcessContext(ctx context.Context, input string) (task.Result, error) {
	g.started <- input
	select {
	case <-g.release:
		return task.TextAnalyzer{}.Process(input)
	case <-ctx.Done():
		return task.Result{}, ctx.Err()
	}
}

func (g *gatedProcessor) open() { g.once.Do(func() { close(g.release) }) }

func (g *gatedProcessor) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-g.started:
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting for a worker to start a task")
	}
}

// running is an application whose Run is executing in the background.
type running struct {
	done chan struct{} // closed when Run returns
	err  error         // result of Run, valid after done is closed
}

// startApp creates the app on a free port and runs it in the background.
// It returns the app, a function that starts the shutdown (like Ctrl+C),
// and the running state.
func startApp(t *testing.T, cfg app.Config, proc task.Processor) (*app.App, context.CancelFunc, *running) {
	t.Helper()
	cfg.Addr = "127.0.0.1:0"
	a, err := app.New(cfg, proc, nil)
	if err != nil {
		t.Fatalf("app.New() error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{done: make(chan struct{})}
	go func() {
		r.err = a.Run(ctx)
		close(r.done)
	}()
	t.Cleanup(func() {
		if g, ok := proc.(*gatedProcessor); ok {
			g.open()
		}
		cancel()
		select {
		case <-r.done:
		case <-time.After(waitTimeout):
		}
	})
	return a, cancel, r
}

func post(t *testing.T, a *app.App, text string) api.TaskResponse {
	t.Helper()
	resp, err := http.Post("http://"+a.Addr()+"/tasks", "application/json",
		strings.NewReader(`{"text":"`+text+`"}`))
	if err != nil {
		t.Fatalf("POST /tasks: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /tasks status = %d, want 202", resp.StatusCode)
	}
	var tr api.TaskResponse
	if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return tr
}

func waitRun(t *testing.T, r *running) error {
	t.Helper()
	select {
	case <-r.done:
		return r.err
	case <-time.After(waitTimeout):
		t.Fatal("Run() did not return")
		return nil
	}
}

func baseConfig() app.Config {
	cfg := app.DefaultConfig()
	cfg.Workers = 2
	cfg.QueueSize = 5
	cfg.TaskTimeout = 0
	return cfg
}

// Graceful shutdown of the whole application: the HTTP server stops, the
// accepted tasks are finished, the workers exit and Run returns nil.
func TestAppGracefulShutdown(t *testing.T) {
	g := newGated()
	a, shutdown, r := startApp(t, baseConfig(), g)

	first := post(t, a, "Hello Go world")
	second := post(t, a, "one two")
	third := post(t, a, "queued task here") // waits in the queue
	g.waitStarted(t)
	g.waitStarted(t)

	shutdown() // like Ctrl+C

	// Run must not return while accepted tasks are still running.
	select {
	case <-r.done:
		t.Fatalf("Run() returned %v before accepted tasks finished", r.err)
	default:
	}

	g.open()
	if err := waitRun(t, r); err != nil {
		t.Fatalf("Run() error: %v", err)
	}

	for _, tr := range []api.TaskResponse{first, second, third} {
		got, err := a.Service().Get(tr.ID)
		if err != nil || got.Status != task.StatusCompleted {
			t.Fatalf("task %d = %+v, %v; want completed", tr.ID, got, err)
		}
	}
	if n := a.Pool().ActiveWorkers(); n != 0 {
		t.Fatalf("ActiveWorkers() = %d after shutdown, want 0", n)
	}
	// The server no longer accepts connections.
	if _, err := http.Get("http://" + a.Addr() + "/health"); err == nil {
		t.Fatal("server still accepts requests after shutdown")
	}
	// The pool rejects any new task.
	tk, _ := a.Service().Create("late")
	if err := a.Pool().Submit(tk.ID); !errors.Is(err, task.ErrPoolStopped) {
		t.Fatalf("Submit() after shutdown error = %v, want ErrPoolStopped", err)
	}
}

// If accepted tasks do not finish before the shutdown deadline, Run reports
// the timeout, the unfinished tasks are canceled (failed, not completed) and
// the workers still exit.
func TestAppShutdownTimeout(t *testing.T) {
	g := newGated() // the gate is never opened
	cfg := baseConfig()
	cfg.ShutdownTimeout = 50 * time.Millisecond
	a, shutdown, r := startApp(t, cfg, g)

	tr := post(t, a, "never finishes on its own")
	g.waitStarted(t)

	shutdown()
	err := waitRun(t, r)
	if !errors.Is(err, task.ErrShutdownTimeout) {
		t.Fatalf("Run() error = %v, want ErrShutdownTimeout", err)
	}

	select {
	case <-a.Pool().Done():
	case <-time.After(waitTimeout):
		t.Fatal("workers did not exit after the forced shutdown")
	}
	got, _ := a.Service().Get(tr.ID)
	if got.Status != task.StatusFailed || !strings.Contains(got.Error, "canceled") {
		t.Fatalf("task = %+v, want failed with context canceled", got)
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	cfg := baseConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.Workers = 1
	if _, err := app.New(cfg, nil, nil); !errors.Is(err, task.ErrInvalidConfig) {
		t.Fatalf("New() error = %v, want ErrInvalidConfig", err)
	}
	cfg = baseConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.ShutdownTimeout = 0
	if _, err := app.New(cfg, nil, nil); !errors.Is(err, task.ErrInvalidConfig) {
		t.Fatalf("New() error = %v, want ErrInvalidConfig", err)
	}
}
