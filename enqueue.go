package gotasks

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"time"

	"github.com/oklog/ulid/v2"
)

// EnqueueOptions configures task enqueueing behavior.
type EnqueueOptions struct {
	// Priority overrides the handler's default priority if set.
	Priority *int

	// RunAt schedules the task for a specific future time.
	RunAt *time.Time

	// Delay schedules the task to run after the given duration.
	Delay time.Duration

	// Recurrence specifies a recurring schedule for the task.
	Recurrence RecurrenceSpec

	// Metadata is optional user-visible key/value metadata.
	Metadata map[string]string
}

// Enqueue creates and persists a new task for execution.
func Enqueue[T any](ctx context.Context, m *Manager, taskType string, payload T, opts EnqueueOptions) (TaskID, error) {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return "", ErrManagerClosed
	}

	handler, ok := m.registry.get(taskType)
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrUnknownTaskType, taskType)
	}

	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("failed to marshal payload: %w", err)
	}

	now := m.opts.Clock.Now()
	id := TaskID(ulid.MustNew(ulid.Timestamp(now), rand.Reader).String())

	status := StatusQueued
	var runAt *time.Time

	if opts.RunAt != nil {
		t := opts.RunAt.UTC()
		runAt = &t
		status = StatusScheduled
	} else if opts.Delay > 0 {
		t := now.Add(opts.Delay)
		runAt = &t
		status = StatusScheduled
	}

	priority := handler.opts.DefaultPriority
	if opts.Priority != nil {
		priority = *opts.Priority
	}

	var recurrence *StoredRecurrence
	if opts.Recurrence != nil {
		recurrence, err = opts.Recurrence.ToStored()
		if err != nil {
			return "", fmt.Errorf("failed to store recurrence: %w", err)
		}
		// If no explicit time set and it's a recurring task, compute first occurrence
		if runAt == nil {
			nextRun, err := opts.Recurrence.NextOccurrence(now)
			if err != nil {
				return "", fmt.Errorf("failed to compute first occurrence: %w", err)
			}
			runAt = &nextRun
			status = StatusScheduled
		}
	}

	record := NewTaskRecord{
		ID:         id,
		Type:       taskType,
		Payload:    payloadJSON,
		Priority:   priority,
		Status:     status,
		RunAt:      runAt,
		Metadata:   opts.Metadata,
		Recurrence: recurrence,
		CreatedAt:  now,
	}

	if _, err := m.store.Insert(ctx, record); err != nil {
		return "", fmt.Errorf("failed to insert task: %w", err)
	}

	m.opts.Logger.Info("task enqueued",
		"task_id", id,
		"task_type", taskType,
		"status", status,
		"priority", priority,
	)

	m.signal()
	return id, nil
}

// EnqueueNow creates an immediately runnable task.
func EnqueueNow[T any](ctx context.Context, m *Manager, taskType string, payload T) (TaskID, error) {
	return Enqueue(ctx, m, taskType, payload, EnqueueOptions{})
}

// EnqueueAt creates a task scheduled for a specific time.
func EnqueueAt[T any](ctx context.Context, m *Manager, taskType string, payload T, runAt time.Time) (TaskID, error) {
	return Enqueue(ctx, m, taskType, payload, EnqueueOptions{RunAt: &runAt})
}

// EnqueueAfter creates a task scheduled after a delay.
func EnqueueAfter[T any](ctx context.Context, m *Manager, taskType string, payload T, delay time.Duration) (TaskID, error) {
	return Enqueue(ctx, m, taskType, payload, EnqueueOptions{Delay: delay})
}
