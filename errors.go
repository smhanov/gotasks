package gotasks

import "errors"

var (
	// ErrManagerClosed is returned when operations are attempted on a closed manager.
	ErrManagerClosed = errors.New("gotasks: manager closed")

	// ErrAlreadyStarted is returned when Start is called on an already-running manager.
	ErrAlreadyStarted = errors.New("gotasks: already started")

	// ErrNotStarted is returned when operations require a started manager.
	ErrNotStarted = errors.New("gotasks: not started")

	// ErrDuplicateTaskType is returned when registering a task type that already exists.
	ErrDuplicateTaskType = errors.New("gotasks: duplicate task type")

	// ErrUnknownTaskType is returned when enqueueing a task with an unregistered type.
	ErrUnknownTaskType = errors.New("gotasks: unknown task type")

	// ErrTaskNotFound is returned when a task ID cannot be located in the store.
	ErrTaskNotFound = errors.New("gotasks: task not found")

	// ErrTaskAlreadyTerminal is returned when attempting to modify a task in a terminal state.
	ErrTaskAlreadyTerminal = errors.New("gotasks: task already terminal")

	// ErrTaskNotTerminal is returned when an operation requires a terminal task state.
	ErrTaskNotTerminal = errors.New("gotasks: task not terminal")

	// ErrStoreConflict is returned when an optimistic concurrency conflict is detected.
	ErrStoreConflict = errors.New("gotasks: store conflict")

	// ErrInvalidRecurrence is returned when a recurrence specification is invalid.
	ErrInvalidRecurrence = errors.New("gotasks: invalid recurrence")

	// ErrInvalidOptions is returned when options fail validation.
	ErrInvalidOptions = errors.New("gotasks: invalid options")
)
