package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"golangsis/internal/api"
	"golangsis/internal/task"
)

// waitTimeout is only a safety net so that a broken implementation fails
// instead of hanging. Tests never sleep to "wait until something happens".
const waitTimeout = 5 * time.Second

// gatedProcessor blocks every call until the test opens the gate. It honors
// the context: if the context is canceled first, the call fails with ctx.Err().
type gatedProcessor struct {
	started chan string
	release chan struct{}
	once    sync.Once
}

func newGated() *gatedProcessor {
	return &gatedProcessor{started: make(chan string, 1000), release: make(chan struct{})}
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

// env is a test environment: service, pool and HTTP handler.
type env struct {
	svc     *task.Service
	pool    *task.Pool
	handler http.Handler
}

func newEnv(t *testing.T, proc task.Processor, workers, queue int, opts ...task.PoolOption) *env {
	t.Helper()
	svc := task.NewService(task.NewMemoryRepository(), proc)
	pool, err := task.NewPool(svc, workers, queue, opts...)
	if err != nil {
		t.Fatalf("NewPool() error: %v", err)
	}
	t.Cleanup(func() {
		if g, ok := proc.(*gatedProcessor); ok {
			g.open()
		}
		pool.Stop()
	})
	return &env{svc: svc, pool: pool, handler: api.New(svc, pool, nil)}
}

// do sends a request to the handler and returns the recorded response.
func (e *env) do(t *testing.T, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, body io.Reader) T {
	t.Helper()
	var v T
	if err := json.NewDecoder(body).Decode(&v); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return v
}

func wantCode(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status code = %d, want %d; body: %s", rec.Code, want, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}
}

func createTask(t *testing.T, e *env, text string) api.TaskResponse {
	t.Helper()
	body, _ := json.Marshal(api.CreateTaskRequest{Text: text})
	rec := e.do(t, http.MethodPost, "/tasks", string(body))
	wantCode(t, rec, http.StatusAccepted)
	return decode[api.TaskResponse](t, rec.Body)
}

func getTask(t *testing.T, e *env, id int) api.TaskResponse {
	t.Helper()
	rec := e.do(t, http.MethodGet, fmt.Sprintf("/tasks/%d", id), "")
	wantCode(t, rec, http.StatusOK)
	return decode[api.TaskResponse](t, rec.Body)
}

func TestCreateTaskReturnsAccepted(t *testing.T) {
	e := newEnv(t, task.TextAnalyzer{}, 2, 5)

	rec := e.do(t, http.MethodPost, "/tasks", `{"text":"Hello Go world"}`)
	wantCode(t, rec, http.StatusAccepted)

	got := decode[api.TaskResponse](t, rec.Body)
	if got.ID != 1 {
		t.Fatalf("id = %d, want 1", got.ID)
	}
	switch got.Status {
	case task.StatusQueued, task.StatusProcessing, task.StatusCompleted:
	default:
		t.Fatalf("status = %q, want queued/processing/completed", got.Status)
	}
	if loc := rec.Header().Get("Location"); loc != "/tasks/1" {
		t.Fatalf("Location = %q, want /tasks/1", loc)
	}

	// The task really exists in the service.
	if _, err := e.svc.Get(got.ID); err != nil {
		t.Fatalf("task was not stored: %v", err)
	}
}

func TestCreateTaskInvalidRequests(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		body        string
		wantCode    int
		wantErr     string
	}{
		{"empty text", "application/json", `{"text":""}`, http.StatusBadRequest, "empty"},
		{"whitespace text", "application/json", `{"text":"   \n\t"}`, http.StatusBadRequest, "empty"},
		{"missing text field", "application/json", `{}`, http.StatusBadRequest, "empty"},
		{"malformed JSON", "application/json", `{"text": "abc"`, http.StatusBadRequest, "malformed JSON"},
		{"not JSON at all", "application/json", `hello`, http.StatusBadRequest, "malformed JSON"},
		{"two JSON objects", "application/json", `{"text":"a"}{"text":"b"}`, http.StatusBadRequest, "single JSON object"},
		{"wrong field type", "application/json", `{"text":123}`, http.StatusBadRequest, `"text"`},
		{"unknown field", "application/json", `{"text":"a","extra":1}`, http.StatusBadRequest, "unknown field"},
		{"empty body", "application/json", ``, http.StatusBadRequest, "empty"},
		{"wrong content type", "text/plain", `{"text":"a"}`, http.StatusUnsupportedMediaType, "application/json"},
		{"text too long", "application/json",
			`{"text":"` + strings.Repeat("a", task.MaxInputBytes+1) + `"}`, http.StatusBadRequest, "too long"},
		{"body too large", "application/json",
			`{"text":"` + strings.Repeat("a", 3*task.MaxInputBytes) + `"}`, http.StatusRequestEntityTooLarge, "larger than"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, task.TextAnalyzer{}, 2, 5)
			req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(tt.body))
			req.Header.Set("Content-Type", tt.contentType)
			rec := httptest.NewRecorder()
			e.handler.ServeHTTP(rec, req)

			wantCode(t, rec, tt.wantCode)
			got := decode[api.ErrorResponse](t, rec.Body)
			if !strings.Contains(got.Error, tt.wantErr) {
				t.Fatalf("error = %q, want it to contain %q", got.Error, tt.wantErr)
			}
			if n := len(e.svc.List()); n != 0 {
				t.Fatalf("an invalid request created %d tasks, want 0", n)
			}
		})
	}
}

func TestGetExistingTask(t *testing.T) {
	e := newEnv(t, task.TextAnalyzer{}, 2, 5)
	created := createTask(t, e, "Go is simple. Go is fast.")
	e.pool.Stop() // waits until the accepted task is processed

	got := getTask(t, e, created.ID)
	if got.ID != created.ID || got.Status != task.StatusCompleted {
		t.Fatalf("task = %+v, want id %d completed", got, created.ID)
	}
	if got.Text != "Go is simple. Go is fast." {
		t.Fatalf("text = %q", got.Text)
	}
	want := api.ResultResponse{
		Words: 6, UniqueWords: 4, Characters: 25, Lines: 1,
		LongestWord: "simple", MostFrequentWord: "go", MostFrequentCount: 2,
	}
	if got.Result == nil || *got.Result != want {
		t.Fatalf("result = %+v, want %+v", got.Result, want)
	}
	if got.Error != "" {
		t.Fatalf("error = %q, want empty", got.Error)
	}
}

func TestGetTaskErrors(t *testing.T) {
	e := newEnv(t, task.TextAnalyzer{}, 2, 5)
	tests := []struct {
		path string
		code int
	}{
		{"/tasks/42", http.StatusNotFound},
		{"/tasks/abc", http.StatusBadRequest},
		{"/tasks/0", http.StatusBadRequest},
		{"/tasks/-1", http.StatusBadRequest},
	}
	for _, tt := range tests {
		rec := e.do(t, http.MethodGet, tt.path, "")
		wantCode(t, rec, tt.code)
		if msg := decode[api.ErrorResponse](t, rec.Body).Error; msg == "" {
			t.Fatalf("GET %s: empty error message", tt.path)
		}
	}
}

func TestMethodNotAllowed(t *testing.T) {
	e := newEnv(t, task.TextAnalyzer{}, 2, 5)
	for _, tc := range []struct{ method, path string }{
		{http.MethodDelete, "/tasks"},
		{http.MethodPut, "/tasks/1"},
	} {
		rec := e.do(t, tc.method, tc.path, "")
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s: status = %d, want 405", tc.method, tc.path, rec.Code)
		}
	}
}

func TestListTasksAndHealth(t *testing.T) {
	e := newEnv(t, task.TextAnalyzer{}, 2, 5)
	createTask(t, e, "one")
	createTask(t, e, "two")

	rec := e.do(t, http.MethodGet, "/tasks", "")
	wantCode(t, rec, http.StatusOK)
	list := decode[[]api.TaskResponse](t, rec.Body)
	if len(list) != 2 || list[0].ID != 1 || list[1].ID != 2 {
		t.Fatalf("list = %+v, want tasks 1 and 2", list)
	}

	wantCode(t, e.do(t, http.MethodGet, "/health", ""), http.StatusOK)
}

// POST /tasks returns before the task is processed; the processing happens in
// the worker pool and its progress is visible through GET /tasks/{id}.
func TestHTTPIsAsynchronousThroughWorkerPool(t *testing.T) {
	g := newGated()
	e := newEnv(t, g, 2, 5)

	// The processor is blocked, yet POST returns 202 immediately.
	created := createTask(t, e, "Hello Go world")
	g.waitStarted(t)

	running := getTask(t, e, created.ID)
	if running.Status != task.StatusProcessing || running.Result != nil {
		t.Fatalf("task = %+v, want processing without result", running)
	}

	g.open()
	e.pool.Stop()

	done := getTask(t, e, created.ID)
	if done.Status != task.StatusCompleted || done.Result == nil || done.Result.Words != 3 {
		t.Fatalf("task = %+v, want completed with 3 words", done)
	}
}

// Many clients create and read tasks at the same time over a real HTTP server.
// Run with -race to detect data races.
func TestConcurrentHTTPRequests(t *testing.T) {
	const clients = 50
	e := newEnv(t, task.TextAnalyzer{}, 4, clients)
	srv := httptest.NewServer(e.handler)
	defer srv.Close()

	ids := make(chan int, clients)
	errs := make(chan error, 2*clients)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			words := strings.TrimSpace(strings.Repeat("go ", i+1)) // i+1 words
			body, _ := json.Marshal(api.CreateTaskRequest{Text: words})
			resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewReader(body))
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusAccepted {
				errs <- fmt.Errorf("POST status = %d", resp.StatusCode)
				return
			}
			var tr api.TaskResponse
			if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
				errs <- err
				return
			}
			ids <- tr.ID

			// Read it back concurrently with the other clients and the workers.
			get, err := http.Get(fmt.Sprintf("%s/tasks/%d", srv.URL, tr.ID))
			if err != nil {
				errs <- err
				return
			}
			get.Body.Close()
			if get.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("GET status = %d", get.StatusCode)
			}
		}(i)
	}
	wg.Wait()
	close(ids)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	seen := make(map[int]bool)
	for id := range ids {
		if seen[id] {
			t.Fatalf("duplicate task id %d", id)
		}
		seen[id] = true
	}
	if len(seen) != clients {
		t.Fatalf("got %d unique ids, want %d", len(seen), clients)
	}

	e.pool.Stop()
	for id := range seen {
		got := getTask(t, e, id)
		if got.Status != task.StatusCompleted {
			t.Fatalf("task %d status = %q, want completed", id, got.Status)
		}
		// Each task must have its own result: word count equals the number of "go" words.
		if want := len(strings.Fields(e.mustInput(t, id))); got.Result.Words != want {
			t.Fatalf("task %d words = %d, want %d", id, got.Result.Words, want)
		}
	}
}

func (e *env) mustInput(t *testing.T, id int) string {
	t.Helper()
	tk, err := e.svc.Get(id)
	if err != nil {
		t.Fatalf("Get(%d): %v", id, err)
	}
	return tk.Input
}

func TestFullQueueReturnsServiceUnavailable(t *testing.T) {
	g := newGated()
	e := newEnv(t, g, 2, 1) // 2 workers, queue of 1

	createTask(t, e, "first")
	createTask(t, e, "second")
	g.waitStarted(t)
	g.waitStarted(t) // both workers are busy
	queued := createTask(t, e, "third")
	if queued.Status != task.StatusQueued {
		t.Fatalf("third task status = %q, want queued", queued.Status)
	}

	rec := e.do(t, http.MethodPost, "/tasks", `{"text":"fourth"}`)
	wantCode(t, rec, http.StatusServiceUnavailable)
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("Retry-After header is missing")
	}
	if msg := decode[api.ErrorResponse](t, rec.Body).Error; !strings.Contains(msg, "queue is full") {
		t.Fatalf("error = %q", msg)
	}
	// The rejected task is not left behind.
	if n := len(e.svc.List()); n != 3 {
		t.Fatalf("stored tasks = %d, want 3", n)
	}

	// Once the workers free up, the accepted tasks finish normally.
	g.open()
	e.pool.Stop()
	for id := 1; id <= 3; id++ {
		if got := getTask(t, e, id); got.Status != task.StatusCompleted {
			t.Fatalf("task %d status = %q, want completed", id, got.Status)
		}
	}
}

// Canceling the HTTP request context (client disconnects after the response)
// must not cancel the task that was already accepted.
func TestRequestCancellationDoesNotCancelAcceptedTask(t *testing.T) {
	g := newGated() // would fail the task if its context were canceled
	e := newEnv(t, g, 2, 5)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"text":"Hello Go world"}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	wantCode(t, rec, http.StatusAccepted)
	created := decode[api.TaskResponse](t, rec.Body)

	g.waitStarted(t)
	cancel() // the request context is gone while the task is processing
	g.open()
	e.pool.Stop()

	got := getTask(t, e, created.ID)
	if got.Status != task.StatusCompleted || got.Result == nil || got.Result.Words != 3 {
		t.Fatalf("task = %+v, want completed with 3 words", got)
	}
}

// A task that exceeds the pool's task timeout is reported as failed via HTTP.
func TestTaskTimeoutVisibleThroughHTTP(t *testing.T) {
	g := newGated() // the gate is never opened: only the timeout ends the task
	e := newEnv(t, g, 2, 5, task.WithTaskTimeout(20*time.Millisecond))

	created := createTask(t, e, "slow")
	g.waitStarted(t)
	e.pool.Stop()

	got := getTask(t, e, created.ID)
	if got.Status != task.StatusFailed {
		t.Fatalf("status = %q, want failed", got.Status)
	}
	if got.Result != nil {
		t.Fatalf("a timed-out task must not have a result: %+v", got.Result)
	}
	if !strings.Contains(got.Error, "deadline exceeded") {
		t.Fatalf("error = %q, want deadline exceeded", got.Error)
	}
}

func TestCreateAfterShutdownIsRejected(t *testing.T) {
	e := newEnv(t, task.TextAnalyzer{}, 2, 5)
	if err := e.pool.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}

	rec := e.do(t, http.MethodPost, "/tasks", `{"text":"too late"}`)
	wantCode(t, rec, http.StatusServiceUnavailable)
	if msg := decode[api.ErrorResponse](t, rec.Body).Error; !strings.Contains(msg, "shutting down") {
		t.Fatalf("error = %q", msg)
	}
	if n := len(e.svc.List()); n != 0 {
		t.Fatalf("stored tasks = %d, want 0", n)
	}
	// Reading still works during/after shutdown.
	wantCode(t, e.do(t, http.MethodGet, "/tasks", ""), http.StatusOK)
}
