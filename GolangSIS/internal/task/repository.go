package task

import "sort"

// Repository is the storage abstraction used by the Service.
// Today it is in memory; later checkpoints may add other implementations.
type Repository interface {
	// Create stores a new task, assigning it a unique ID.
	Create(input string) (Task, error)
	// Get returns the task with the given ID or ErrNotFound.
	Get(id int) (Task, error)
	// Update replaces a stored task or returns ErrNotFound.
	Update(t Task) error
	// List returns all tasks ordered by ID.
	List() []Task
}

// MemoryRepository keeps tasks in a map. It stores and returns Task values
// (copies), so changing a returned task never silently changes the stored one.
type MemoryRepository struct {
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
	t, ok := r.tasks[id]
	if !ok {
		return Task{}, ErrNotFound
	}
	return t, nil
}

// Update overwrites an existing task.
func (r *MemoryRepository) Update(t Task) error {
	if _, ok := r.tasks[t.ID]; !ok {
		return ErrNotFound
	}
	r.tasks[t.ID] = t
	return nil
}

// List returns all tasks sorted by ID.
func (r *MemoryRepository) List() []Task {
	list := make([]Task, 0, len(r.tasks))
	for _, t := range r.tasks {
		list = append(list, t)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}
