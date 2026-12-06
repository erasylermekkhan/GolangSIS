package task

import (
	"sort"
	"sync"
)

// Repository is the storage abstraction used by the Service.
// Implementations must be safe for concurrent use by multiple goroutines.
type Repository interface {
	// Create stores a new task, assigning it a unique ID.
	Create(input string) (Task, error)
	// Get returns the task with the given ID or ErrNotFound.
	Get(id int) (Task, error)
	// Update replaces a stored task or returns ErrNotFound.
	Update(t Task) error
	// Modify atomically applies fn to the stored task with the given ID.
	// The read, the change and the write happen under one lock, so no other
	// goroutine can see or change the task in between. If fn returns an error,
	// the stored task is left unchanged. Modify returns a copy of the stored task.
	// fn must be short and must not call the repository.
	Modify(id int, fn func(*Task) error) (Task, error)
	// Delete removes the task with the given ID or returns ErrNotFound.
	Delete(id int) error
	// List returns all tasks ordered by ID.
	List() []Task
}

// MemoryRepository keeps tasks in a map. It stores and returns Task values
// (copies), so changing a returned task never silently changes the stored one.
//
// A sync.RWMutex protects both the map and the nextID counter:
// readers (Get, List) share the read lock, writers (Create, Update, Modify)
// take the exclusive lock. Because tasks are stored by value, no pointer into
// the map ever leaves the repository, so the lock protects the task fields too.
type MemoryRepository struct {
	mu     sync.RWMutex
	tasks  map[int]Task
	nextID int
}

// NewMemoryRepository creates an empty in-memory repository.
func NewMemoryRepository() *MemoryRepository {
	return &MemoryRepository{
		tasks:  make(map[int]Task),
		nextID: 1,
	}
}

// Create validates the input, assigns the next unique ID and stores the task.
func (r *MemoryRepository) Create(input string) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	t, err := New(r.nextID, input)
	if err != nil {
		return Task{}, err
	}
	r.tasks[t.ID] = t
	r.nextID++
	return t, nil
}

// Get returns a copy of the stored task.
func (r *MemoryRepository) Get(id int) (Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	t, ok := r.tasks[id]
	if !ok {
		return Task{}, ErrNotFound
	}
	return t, nil
}

// Update overwrites an existing task.
func (r *MemoryRepository) Update(t Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.tasks[t.ID]; !ok {
		return ErrNotFound
	}
	r.tasks[t.ID] = t
	return nil
}

// Modify atomically applies fn to the task with the given ID.
func (r *MemoryRepository) Modify(id int, fn func(*Task) error) (Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	stored, ok := r.tasks[id]
	if !ok {
		return Task{}, ErrNotFound
	}
	updated := stored // work on a copy so a failing fn cannot leave a half-changed task
	if err := fn(&updated); err != nil {
		return stored, err
	}
	r.tasks[id] = updated
	return updated, nil
}

// Delete removes the task with the given ID.
func (r *MemoryRepository) Delete(id int) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.tasks[id]; !ok {
		return ErrNotFound
	}
	delete(r.tasks, id)
	return nil
}

// List returns all tasks sorted by ID.
func (r *MemoryRepository) List() []Task {
	r.mu.RLock()
	list := make([]Task, 0, len(r.tasks))
	for _, t := range r.tasks {
		list = append(list, t)
	}
	r.mu.RUnlock()

	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}
