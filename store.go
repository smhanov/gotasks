package gotasks

import (
	"context"
	"encoding/json"
	"time"
)

// Store is the minimal persistence interface required by the task runner.
//
// All implementations must be safe for concurrent use by multiple goroutines.
// The interface is intentionally task-specific rather than a generic CRUD
// repository, modeling the exact operations the runner needs.
type Store interface {
	// ReconcileStartup resets interrupted tasks on process startup.
	// Tasks in "running" state are reset to "queued".
	// Tasks with cancel_requested=true and status "running" are reset to "queued"
	// (they will be cancelled when next claimed).
	ReconcileStartup(ctx context.Context, now time.Time) error

	// Insert persists a new task record.
	Insert(ctx context.Context, t NewTaskRecord) (Task, error)

	// ClaimNextRunnable atomically selects and claims the highest-priority
	// runnable task, transitioning it to "running". Returns (nil, nil) if
	// no task is available.
	ClaimNextRunnable(ctx context.Context, req ClaimRequest) (*Task, error)

	// MarkCompleted transitions a task to "completed".
	MarkCompleted(ctx context.Context, id TaskID, version int64, now time.Time) error

	// MarkCancelled transitions a task to "cancelled".
	MarkCancelled(ctx context.Context, id TaskID, version int64, now time.Time, reason string) error

	// MarkError transitions a task to "error" with error details.
	MarkError(ctx context.Context, id TaskID, version int64, now time.Time, taskErr TaskError) error

	// Reschedule transitions a task to "scheduled" with a new run_at time.
	// Used for retries and recurring task rescheduling.
	Reschedule(ctx context.Context, id TaskID, version int64, nextRunAt time.Time, now time.Time, taskErr *TaskError) error

	// RequestCancel sets the cancel_requested flag on a task.
	// If the task is queued or scheduled, it transitions to "cancelled".
	// If the task is running, it sets cancel_requested=true.
	// Returns the updated task record.
	RequestCancel(ctx context.Context, id TaskID, now time.Time, reason string) (Task, error)

	// DeleteTerminal permanently removes a task record once it has reached a
	// terminal state.
	DeleteTerminal(ctx context.Context, id TaskID) error

	// RescheduleRecurring resets a completed recurring task for its next run.
	// It sets status to "scheduled", updates run_at, resets attempts and error fields.
	RescheduleRecurring(ctx context.Context, id TaskID, version int64, nextRunAt time.Time, now time.Time) error
}

// ClaimRequest contains parameters for claiming the next runnable task.
type ClaimRequest struct {
	// Now is the current time, used for evaluating scheduled tasks.
	Now time.Time

	// ExcludeTypes lists task types that should be excluded from claiming,
	// typically because they have reached their concurrency limit.
	ExcludeTypes []string
}

// NewTaskRecord contains the data needed to insert a new task.
type NewTaskRecord struct {
	ID         TaskID
	Type       string
	Payload    json.RawMessage
	Priority   int
	Status     Status
	RunAt      *time.Time
	Metadata   map[string]string
	Recurrence *StoredRecurrence
	CreatedAt  time.Time
}
