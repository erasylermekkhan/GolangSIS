package task_test

import (
	"errors"
	"testing"

	"golangsis/internal/task"
)

// failingProcessor is a fake Processor that always fails.
type failingProcessor struct{}

func (failingProcessor) Process(string) (task.Result, error) {
	return task.Result{}, errors.New("boom")
}

func newTestService() *task.Service {
	return task.NewService(task.NewMemoryRepository(), task.TextAnalyzer{})
}

func TestServiceCreate(t *testing.T) {
	svc := newTestService()

	got, err := svc.Create("Hello Go world")
	if err != nil {
		t.Fatalf("Create() error: %v", err)
	}
	if got.ID == 0 {
		t.Fatal("created task must have an ID")
	}
	if got.Input != "Hello Go world" {
		t.Fatalf("Input = %q, want %q", got.Input, "Hello Go world")
	}
	if got.Status != task.StatusPending {
		t.Fatalf("Status = %q, want %q", got.Status, task.StatusPending)
	}
}

func TestServiceCreateInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr error
	}{
		{"empty", "", task.ErrEmptyInput},
		{"whitespace", "  \n\t", task.ErrEmptyInput},
		{"invalid utf-8", "\xff\xfe", task.ErrInvalidInput},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := newTestService()
			if _, err := svc.Create(tt.input); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Create() error = %v, want %v", err, tt.wantErr)
			}
			if n := len(svc.List()); n != 0 {
				t.Fatalf("invalid task must not be stored, but %d tasks exist", n)
			}
		})
	}
}

func TestServiceGet(t *testing.T) {
	svc := newTestService()
	created, _ := svc.Create("find me")

	got, err := svc.Get(created.ID)
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}
	if got.ID != created.ID || got.Input != "find me" {
		t.Fatalf("Get() = %+v, want task %d with input %q", got, created.ID, "find me")
	}
}

func TestServiceGetNotFound(t *testing.T) {
	svc := newTestService()
	if _, err := svc.Get(42); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("Get() error = %v, want ErrNotFound", err)
	}
}

func TestServiceProcess(t *testing.T) {
	svc := newTestService()
	created, _ := svc.Create("Go is simple. Go is fast. Go is fun!")

	done, err := svc.Process(created.ID)
	if err != nil {
		t.Fatalf("Process() error: %v", err)
	}

	want := task.Result{
		Words: 9, UniqueWords: 5, Characters: 36, Lines: 1,
		LongestWord: "simple", MostFrequentWord: "go", MostFrequentCount: 3,
	}
	if done.Result != want {
		t.Fatalf("Result = %+v, want %+v", done.Result, want)
	}
	if done.Status != task.StatusCompleted {
		t.Fatalf("Status = %q, want %q", done.Status, task.StatusCompleted)
	}

	// The result and the state must also be saved in the repository.
	stored, err := svc.Get(created.ID)
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}
	if stored.Status != task.StatusCompleted || stored.Result != want {
		t.Fatalf("stored task = %+v, want completed with result %+v", stored, want)
	}
}

func TestServiceProcessTwiceIsInvalid(t *testing.T) {
	svc := newTestService()
	created, _ := svc.Create("process me once")

	if _, err := svc.Process(created.ID); err != nil {
		t.Fatalf("first Process() error: %v", err)
	}
	_, err := svc.Process(created.ID)
	if !errors.Is(err, task.ErrInvalidTransition) {
		t.Fatalf("second Process() error = %v, want ErrInvalidTransition", err)
	}

	stored, _ := svc.Get(created.ID)
	if stored.Status != task.StatusCompleted || stored.Result.Words != 3 {
		t.Fatalf("a rejected operation must not change the task: %+v", stored)
	}
}

func TestServiceProcessNotFound(t *testing.T) {
	svc := newTestService()
	if _, err := svc.Process(7); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("Process() error = %v, want ErrNotFound", err)
	}
}

func TestServiceProcessFailure(t *testing.T) {
	svc := task.NewService(task.NewMemoryRepository(), failingProcessor{})
	created, _ := svc.Create("anything")

	if _, err := svc.Process(created.ID); err == nil {
		t.Fatal("Process() must return the processor's error")
	}

	stored, _ := svc.Get(created.ID)
	if stored.Status != task.StatusFailed {
		t.Fatalf("Status = %q, want %q", stored.Status, task.StatusFailed)
	}
	if stored.Error != "boom" {
		t.Fatalf("Error = %q, want %q", stored.Error, "boom")
	}

	// A failed task is terminal and cannot be processed again.
	if _, err := svc.Process(created.ID); !errors.Is(err, task.ErrInvalidTransition) {
		t.Fatalf("Process() on failed task: error = %v, want ErrInvalidTransition", err)
	}
}

func TestMultipleIndependentTasks(t *testing.T) {
	svc := newTestService()

	a, _ := svc.Create("alpha alpha beta")
	b, _ := svc.Create("one two three four")
	c, _ := svc.Create("untouched task")

	if a.ID == b.ID || b.ID == c.ID || a.ID == c.ID {
		t.Fatalf("IDs must be unique: %d, %d, %d", a.ID, b.ID, c.ID)
	}

	if _, err := svc.Process(a.ID); err != nil {
		t.Fatalf("Process(a) error: %v", err)
	}
	if _, err := svc.Process(b.ID); err != nil {
		t.Fatalf("Process(b) error: %v", err)
	}

	gotA, _ := svc.Get(a.ID)
	gotB, _ := svc.Get(b.ID)
	gotC, _ := svc.Get(c.ID)

	if gotA.Result.Words != 3 || gotA.Result.MostFrequentWord != "alpha" {
		t.Errorf("task A has wrong result: %+v", gotA.Result)
	}
	if gotB.Result.Words != 4 || gotB.Result.MostFrequentCount != 1 {
		t.Errorf("task B has wrong result: %+v", gotB.Result)
	}
	if gotC.Status != task.StatusPending || gotC.Result != (task.Result{}) {
		t.Errorf("task C must stay untouched: %+v", gotC)
	}
	if gotA.Input != "alpha alpha beta" || gotB.Input != "one two three four" {
		t.Errorf("inputs were mixed up: %q, %q", gotA.Input, gotB.Input)
	}

	if n := len(svc.List()); n != 3 {
		t.Fatalf("List() returned %d tasks, want 3", n)
	}
}

func TestRepositoryReturnsCopies(t *testing.T) {
	svc := newTestService()
	created, _ := svc.Create("original")

	got, _ := svc.Get(created.ID)
	got.Input = "tampered"
	got.Status = task.StatusCompleted

	again, _ := svc.Get(created.ID)
	if again.Input != "original" || again.Status != task.StatusPending {
		t.Fatalf("stored task was modified through a returned copy: %+v", again)
	}
}
