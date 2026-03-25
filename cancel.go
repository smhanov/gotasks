package gotasks

import (
	"context"
	"fmt"
)

// Cancel requests cancellation of a task.
//
// If the task is queued or scheduled, it transitions immediately to "cancelled".
// If the task is running, the cancel_requested flag is set and the in-memory
// handler context is cancelled. The handler should observe ctx.Done() and return
// context.Canceled for the task to be marked as cancelled.
func Cancel(ctx context.Context, m *Manager, id TaskID, reason string) error {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return ErrManagerClosed
	}

	now := m.opts.Clock.Now()
	task, err := m.store.RequestCancel(ctx, id, now, reason)
	if err != nil {
		return fmt.Errorf("failed to request cancellation: %w", err)
	}

	// If the task was running, cancel the in-memory context
	if task.Status == StatusRunning {
		m.cancelRunningTask(id)
	}

	m.opts.Logger.Info("task cancellation requested",
		"task_id", id,
		"task_type", task.Type,
		"status", task.Status,
		"reason", reason,
	)

	return nil
}
