package task

import "fmt"

// Service contains the application logic: it ties together storage and processing.
type Service struct {
	repo      Repository
	processor Processor
}

// NewService builds a Service from a repository and a processor.
func NewService(repo Repository, processor Processor) *Service {
	return &Service{repo: repo, processor: processor}
}

// Create validates the input and stores a new pending task.
func (s *Service) Create(input string) (Task, error) {
	t, err := s.repo.Create(input)
	if err != nil {
		return Task{}, fmt.Errorf("create task: %w", err)
	}
	return t, nil
}

// Get returns the task with the given ID.
func (s *Service) Get(id int) (Task, error) {
	t, err := s.repo.Get(id)
	if err != nil {
		return Task{}, fmt.Errorf("get task %d: %w", id, err)
	}
	return t, nil
}

// List returns all tasks.
func (s *Service) List() []Task {
	return s.repo.List()
}

// Process runs the task through its lifecycle:
// Pending -> Processing -> Completed (or Failed if the processor returns an error).
// Processing a task that is not Pending returns ErrInvalidTransition.
func (s *Service) Process(id int) (Task, error) {
	t, err := s.repo.Get(id)
	if err != nil {
		return Task{}, fmt.Errorf("process task %d: %w", id, err)
	}

	if err := t.Start(); err != nil {
		return t, err
	}
	if err := s.repo.Update(t); err != nil { // the stored task is now "processing"
		return Task{}, err
	}

	res, procErr := s.processor.Process(t.Input)
	if procErr != nil {
		if err := t.Fail(procErr); err != nil {
			return t, err
		}
		if err := s.repo.Update(t); err != nil {
			return Task{}, err
		}
		return t, fmt.Errorf("process task %d: %w", id, procErr)
	}

	if err := t.Complete(res); err != nil {
		return t, err
	}
	if err := s.repo.Update(t); err != nil {
		return Task{}, err
	}
	return t, nil
}
