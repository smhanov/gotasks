// Package gotasks provides a persistent background task runner for Go applications.
//
// It is designed for single-process use with worker goroutines, offering typed
// task payloads, retries, delayed execution, recurring schedules, per-task-type
// concurrency limits, and cooperative cancellation.
//
// Tasks are persisted in durable storage and survive process restarts with
// at-least-once execution semantics. Handlers should be idempotent.
package gotasks

import (
	"encoding/json"
	"time"
)

// TaskID is a unique identifier for a task instance, formatted as a ULID.
type TaskID string

// Status represents the current state of a task in its lifecycle.
type Status string

const (
	StatusQueued    Status = "queued"
	StatusScheduled Status = "scheduled"
	StatusRunning   Status = "running"
	StatusCompleted Status = "completed"
	StatusError     Status = "error"
	StatusCancelled Status = "cancelled"
)

// IsTerminal returns true if the status is a terminal state.
func (s Status) IsTerminal() bool {
	return s == StatusCompleted || s == StatusError || s == StatusCancelled
}

// Task is the read-only representation of a persisted task record.
type Task struct {
	ID       TaskID `json:"id" db:"id"`
	Type     string `json:"type" db:"type"`
	Status   Status `json:"status" db:"status"`
	Priority int    `json:"priority" db:"priority"`

	Payload  json.RawMessage   `json:"payload" db:"payload_json"`
	Metadata map[string]string `json:"metadata,omitempty"`

	Attempts    int  `json:"attempts" db:"attempts"`
	MaxAttempts *int `json:"max_attempts,omitempty" db:"max_attempts"`

	RunAt     *time.Time `json:"run_at,omitempty" db:"run_at"`
	LastRunAt *time.Time `json:"last_run_at,omitempty"`
	NextRunAt *time.Time `json:"next_run_at,omitempty"`

	CancelRequested   bool       `json:"cancel_requested" db:"cancel_requested"`
	CancelReason      string     `json:"cancel_reason,omitempty" db:"cancel_reason"`
	CancelRequestedAt *time.Time `json:"cancel_requested_at,omitempty" db:"cancel_requested_at"`

	LastError *TaskError `json:"last_error,omitempty"`

	Recurrence *StoredRecurrence `json:"recurrence,omitempty"`

	CreatedAt  time.Time  `json:"created_at" db:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at" db:"updated_at"`
	StartedAt  *time.Time `json:"started_at,omitempty" db:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty" db:"finished_at"`

	Version int64 `json:"version" db:"version"`
}

// TaskError contains error information from the last failed execution.
type TaskError struct {
	Message string    `json:"message"`
	Type    string    `json:"type,omitempty"`
	Details string    `json:"details,omitempty"`
	At      time.Time `json:"at"`
}

// Clock is an interface for obtaining the current time, useful for testing.
type Clock interface {
	Now() time.Time
}

// realClock is the default Clock implementation using time.Now().
type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }
