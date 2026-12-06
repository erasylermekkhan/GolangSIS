// Package api exposes the SIS task service over HTTP using only net/http.
//
// Endpoints:
//
//	POST /tasks       create a task and submit it to the worker pool (202 Accepted)
//	GET  /tasks/{id}  get the current state of a task and its result, if ready
//	GET  /tasks       list all tasks
//	GET  /health      liveness check
//
// Handlers never process tasks themselves: POST /tasks only creates the task and
// hands its ID to the worker pool, then returns immediately.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"time"

	"golangsis/internal/task"
)

// maxBodyBytes limits the size of a request body. A valid task text is at most
// task.MaxInputBytes; the extra room is for the JSON syntax and escaping.
const maxBodyBytes = 2*task.MaxInputBytes + 1024

// Handler serves the HTTP API. It is safe for concurrent use: all shared state
// lives in the Service (repository with a mutex) and the Pool.
type Handler struct {
	svc  *task.Service
	pool *task.Pool
	log  *slog.Logger
	mux  *http.ServeMux
}

// New builds the HTTP handler. logger may be nil (logging is then disabled).
func New(svc *task.Service, pool *task.Pool, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	h := &Handler{svc: svc, pool: pool, log: logger, mux: http.NewServeMux()}
	// Method-aware patterns (Go 1.22+): a wrong method gets 405 automatically.
	h.mux.HandleFunc("POST /tasks", h.createTask)
	h.mux.HandleFunc("GET /tasks", h.listTasks)
	h.mux.HandleFunc("GET /tasks/{id}", h.getTask)
	h.mux.HandleFunc("GET /health", h.health)
	return h
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

// CreateTaskRequest is the body of POST /tasks.
type CreateTaskRequest struct {
	Text string `json:"text"`
}

// ResultResponse is the analysis result of a completed task.
type ResultResponse struct {
	Words             int    `json:"words"`
	UniqueWords       int    `json:"unique_words"`
	Characters        int    `json:"characters"`
	Lines             int    `json:"lines"`
	LongestWord       string `json:"longest_word"`
	MostFrequentWord  string `json:"most_frequent_word"`
	MostFrequentCount int    `json:"most_frequent_count"`
}

// TaskResponse describes a task in API responses.
// Result is present only for completed tasks, Error only for failed ones.
type TaskResponse struct {
	ID        int             `json:"id"`
	Status    task.Status     `json:"status"`
	Text      string          `json:"text,omitempty"`
	Result    *ResultResponse `json:"result,omitempty"`
	Error     string          `json:"error,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
}

// ErrorResponse is the body of every error response.
type ErrorResponse struct {
	Error string `json:"error"`
}

func toResponse(t task.Task, withText bool) TaskResponse {
	resp := TaskResponse{
		ID:        t.ID,
		Status:    t.Status,
		Error:     t.Error,
		CreatedAt: t.CreatedAt,
		UpdatedAt: t.UpdatedAt,
	}
	if withText {
		resp.Text = t.Input
	}
	if t.Status == task.StatusCompleted {
		r := t.Result
		resp.Result = &ResultResponse{
			Words:             r.Words,
			UniqueWords:       r.UniqueWords,
			Characters:        r.Characters,
			Lines:             r.Lines,
			LongestWord:       r.LongestWord,
			MostFrequentWord:  r.MostFrequentWord,
			MostFrequentCount: r.MostFrequentCount,
		}
	}
	return resp
}

// createTask handles POST /tasks:
// decode JSON -> validate -> create (Pending) -> submit to the pool -> 202 Accepted.
func (h *Handler) createTask(w http.ResponseWriter, r *http.Request) {
	if ct := r.Header.Get("Content-Type"); ct != "" {
		if mt, _, err := mime.ParseMediaType(ct); err != nil || mt != "application/json" {
			writeError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
			return
		}
	}

	req, status, err := decodeCreateRequest(w, r)
	if err != nil {
		writeError(w, status, err.Error())
		return
	}

	created, err := h.svc.Create(req.Text)
	if err != nil {
		// Only validation errors are possible here (empty, invalid UTF-8, too long).
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Submit only puts the ID into the queue; it never waits for processing.
	// The task's processing context belongs to the pool, not to r.Context(),
	// so the task keeps running after this response is sent.
	if err := h.pool.Submit(created.ID); err != nil {
		// The task was not accepted. Nobody has seen its ID yet, so remove it
		// instead of leaving an orphan "pending" task behind.
		if delErr := h.svc.Delete(created.ID); delErr != nil {
			h.log.Error("remove rejected task", "id", created.ID, "err", delErr)
		}
		switch {
		case errors.Is(err, task.ErrQueueFull):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "task queue is full, try again later")
		case errors.Is(err, task.ErrPoolStopped):
			writeError(w, http.StatusServiceUnavailable, "server is shutting down, new tasks are not accepted")
		default:
			h.log.Error("submit task", "id", created.ID, "err", err)
			writeError(w, http.StatusInternalServerError, "could not submit task")
		}
		return
	}

	// Read the task again: a fast worker may already have started it.
	current, err := h.svc.Get(created.ID)
	if err != nil {
		current = created
		current.Status = task.StatusQueued
	}
	w.Header().Set("Location", "/tasks/"+strconv.Itoa(created.ID))
	writeJSON(w, http.StatusAccepted, toResponse(current, false))
}

// decodeCreateRequest reads and checks the JSON body. On error it returns the
// HTTP status that should be sent.
func decodeCreateRequest(w http.ResponseWriter, r *http.Request) (CreateTaskRequest, int, error) {
	var req CreateTaskRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()

	if err := dec.Decode(&req); err != nil {
		var tooLarge *http.MaxBytesError
		var syntaxErr *json.SyntaxError
		var typeErr *json.UnmarshalTypeError
		switch {
		case errors.As(err, &tooLarge):
			return req, http.StatusRequestEntityTooLarge,
				fmt.Errorf("request body is larger than %d bytes", tooLarge.Limit)
		case errors.Is(err, io.EOF):
			return req, http.StatusBadRequest, errors.New("request body is empty")
		case errors.As(err, &syntaxErr), errors.Is(err, io.ErrUnexpectedEOF):
			return req, http.StatusBadRequest, errors.New("malformed JSON")
		case errors.As(err, &typeErr):
			return req, http.StatusBadRequest,
				fmt.Errorf("field %q must be a %s", typeErr.Field, typeErr.Type)
		default: // e.g. unknown field
			return req, http.StatusBadRequest, fmt.Errorf("invalid request: %v", err)
		}
	}
	// Exactly one JSON object is allowed: `{"text":"a"} {"text":"b"}` is malformed.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return req, http.StatusBadRequest, errors.New("malformed JSON: body must contain a single JSON object")
	}
	return req, 0, nil
}

// getTask handles GET /tasks/{id}.
func (h *Handler) getTask(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		writeError(w, http.StatusBadRequest, "task id must be a positive integer")
		return
	}
	t, err := h.svc.Get(id)
	if errors.Is(err, task.ErrNotFound) {
		writeError(w, http.StatusNotFound, fmt.Sprintf("task %d not found", id))
		return
	}
	if err != nil {
		h.log.Error("get task", "id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "could not get task")
		return
	}
	writeJSON(w, http.StatusOK, toResponse(t, true))
}

// listTasks handles GET /tasks.
func (h *Handler) listTasks(w http.ResponseWriter, _ *http.Request) {
	tasks := h.svc.List()
	resp := make([]TaskResponse, 0, len(tasks))
	for _, t := range tasks {
		resp = append(resp, toResponse(t, false))
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The status line is already sent; an encoding error here can only be a
	// broken connection, and there is nothing useful left to tell the client.
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, ErrorResponse{Error: msg})
}
