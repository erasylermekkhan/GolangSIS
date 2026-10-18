package task_test

import (
	"errors"
	"strings"
	"testing"

	"golangsis/internal/task"
)

func TestValidateInput(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr error
	}{
		{"valid text", "Hello Go world", nil},
		{"empty string", "", task.ErrEmptyInput},
		{"spaces only", "   \t\n ", task.ErrEmptyInput},
		{"invalid utf-8", "abc\xff\xfe", task.ErrInvalidInput},
		{"too long", strings.Repeat("a", task.MaxInputBytes+1), task.ErrInputTooLong},
		{"max length is allowed", strings.Repeat("a", task.MaxInputBytes), nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := task.ValidateInput(tt.input)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ValidateInput() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestStatusTransitions(t *testing.T) {
	tests := []struct {
		from, to task.Status
		want     bool
	}{
		{task.StatusPending, task.StatusProcessing, true},
		{task.StatusProcessing, task.StatusCompleted, true},
		{task.StatusProcessing, task.StatusFailed, true},
		{task.StatusPending, task.StatusCompleted, false},
		{task.StatusPending, task.StatusFailed, false},
		{task.StatusCompleted, task.StatusProcessing, false},
		{task.StatusCompleted, task.StatusPending, false},
		{task.StatusFailed, task.StatusProcessing, false},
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

func TestTaskLifecycleMethods(t *testing.T) {
	tk, err := task.New(1, "some text")
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	if tk.Status != task.StatusPending {
		t.Fatalf("new task status = %q, want %q", tk.Status, task.StatusPending)
	}

	// Cannot complete a task that was never started.
	if err := tk.Complete(task.Result{Words: 2}); !errors.Is(err, task.ErrInvalidTransition) {
		t.Fatalf("Complete() on pending task: error = %v, want ErrInvalidTransition", err)
	}

	if err := tk.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	if err := tk.Start(); !errors.Is(err, task.ErrInvalidTransition) {
		t.Fatalf("second Start(): error = %v, want ErrInvalidTransition", err)
	}

	if err := tk.Complete(task.Result{Words: 2}); err != nil {
		t.Fatalf("Complete() error: %v", err)
	}
	if tk.Status != task.StatusCompleted || tk.Result.Words != 2 {
		t.Fatalf("unexpected task after Complete(): %+v", tk)
	}
	if !tk.Status.IsTerminal() {
		t.Fatal("completed status must be terminal")
	}
}
