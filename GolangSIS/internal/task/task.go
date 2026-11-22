// Package task contains the domain model of the SIS project:
// the Task entity, its lifecycle (Status), input validation and errors.
package task

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// MaxInputBytes is the maximum allowed size of a task's text input.
const MaxInputBytes = 100_000

// Expected application errors. Callers can check them with errors.Is.
var (
	ErrEmptyInput        = errors.New("task input is empty or contains only whitespace")
	ErrInvalidInput      = errors.New("task input is not valid UTF-8 text")
	ErrInputTooLong      = errors.New("task input is too long")
	ErrNotFound          = errors.New("task not found")
	ErrInvalidTransition = errors.New("invalid task state transition")
)

// Status describes the current stage of a task's lifecycle.
type Status string

// Lifecycle: Pending -> Queued -> Processing -> Completed (or Failed).
// A pending task can also be processed synchronously (Pending -> Processing),
// and a queued task goes back to Pending if the queue turns out to be full.
const (
	StatusPending    Status = "pending"
	StatusQueued     Status = "queued"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
)

// allowedTransitions lists, for every status, the statuses it may move to.
// Completed and Failed are terminal states.
var allowedTransitions = map[Status][]Status{
	StatusPending:    {StatusQueued, StatusProcessing},
	StatusQueued:     {StatusProcessing, StatusPending},
	StatusProcessing: {StatusCompleted, StatusFailed},
	StatusCompleted:  nil,
	StatusFailed:     nil,
}

// CanTransitionTo reports whether a task may move from s to next.
// Value receiver: Status is a small immutable value.
func (s Status) CanTransitionTo(next Status) bool {
	for _, allowed := range allowedTransitions[s] {
		if allowed == next {
			return true
		}
	}
	return false
}

// IsTerminal reports whether no further transitions are possible.
func (s Status) IsTerminal() bool {
	return len(allowedTransitions[s]) == 0
}

// Result is the output of processing a text task.
// It holds only plain values, so copying a Result is always safe.
type Result struct {
	Words             int    // number of words (punctuation-only tokens are ignored)
	UniqueWords       int    // number of distinct words, case-insensitive
	Characters        int    // number of characters (runes), spaces included
	Lines             int    // number of lines
	LongestWord       string // longest word (first one wins on ties)
	MostFrequentWord  string // most frequent word (alphabetically first on ties)
	MostFrequentCount int    // how many times MostFrequentWord occurs
}

// Task is a unit of work: a text that must be analyzed.
type Task struct {
	ID        int
	Input     string
	Status    Status
	Result    Result // meaningful only when Status == StatusCompleted
	Error     string // reason of failure, set only when Status == StatusFailed
	CreatedAt time.Time
	UpdatedAt time.Time
}

// ValidateInput checks the domain rules for the text of a task.
func ValidateInput(input string) error {
	switch {
	case strings.TrimSpace(input) == "":
		return ErrEmptyInput
	case !utf8.ValidString(input):
		return ErrInvalidInput
	case len(input) > MaxInputBytes:
		return fmt.Errorf("%w: %d bytes, maximum is %d", ErrInputTooLong, len(input), MaxInputBytes)
	}
	return nil
}

// New creates a pending task with the given id after validating the input.
func New(id int, input string) (Task, error) {
	if err := ValidateInput(input); err != nil {
		return Task{}, err
	}
	now := time.Now()
	return Task{
		ID:        id,
		Input:     input,
		Status:    StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
	}, nil
}

// transition moves the task to a new status if the lifecycle allows it.
// Pointer receiver: the method modifies the task.
func (t *Task) transition(next Status) error {
	if !t.Status.CanTransitionTo(next) {
		return fmt.Errorf("%w: task %d cannot go from %q to %q", ErrInvalidTransition, t.ID, t.Status, next)
	}
	t.Status = next
	t.UpdatedAt = time.Now()
	return nil
}

// Enqueue moves the task from Pending to Queued (it is accepted by the worker pool).
func (t *Task) Enqueue() error {
	return t.transition(StatusQueued)
}

// Unqueue moves the task from Queued back to Pending.
// It is used to roll back an Enqueue when the queue turned out to be full.
func (t *Task) Unqueue() error {
	return t.transition(StatusPending)
}

// Start moves the task from Pending (synchronous processing) or
// Queued (a worker took it from the queue) to Processing.
func (t *Task) Start() error {
	return t.transition(StatusProcessing)
}

// Complete stores the result and moves the task from Processing to Completed.
func (t *Task) Complete(res Result) error {
	if err := t.transition(StatusCompleted); err != nil {
		return err
	}
	t.Result = res
	return nil
}

// Fail records the reason and moves the task from Processing to Failed.
func (t *Task) Fail(reason error) error {
	if err := t.transition(StatusFailed); err != nil {
		return err
	}
	t.Error = reason.Error()
	return nil
}
