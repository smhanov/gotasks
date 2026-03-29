package gotasks

import (
	"context"
	"fmt"
)

// Delete permanently removes a terminal task from persistent storage.
//
// Only tasks that have already reached a terminal state can be deleted.
// Use Cancel first if you need to stop a queued, scheduled, or running task.
func Delete(ctx context.Context, m *Manager, id TaskID) error {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return ErrManagerClosed
	}

	if err := m.store.DeleteTerminal(ctx, id); err != nil {
		return fmt.Errorf("failed to delete task: %w", err)
	}

	m.opts.Logger.Info("task deleted",
		"task_id", id,
	)

	return nil
}
