package gotasks

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Options configures the task Manager.
type Options struct {
	// Workers is the number of worker goroutines. Defaults to 4.
	Workers int

	// Logger is the structured logger. Defaults to slog.Default().
	Logger *slog.Logger

	// PollInterval is the fallback polling interval. Defaults to 1s.
	PollInterval time.Duration

	// Clock provides the current time. Defaults to real time.
	Clock Clock
}

func (o Options) withDefaults() Options {
	if o.Workers <= 0 {
		o.Workers = 4
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.PollInterval <= 0 {
		o.PollInterval = time.Second
	}
	if o.Clock == nil {
		o.Clock = realClock{}
	}
	return o
}

// Manager is the central coordinator for task registration, enqueueing, and execution.
type Manager struct {
	store    Store
	opts     Options
	registry *registry

	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	wake    chan struct{}

	// running tracks in-flight task executions per type for concurrency limiting.
	// Only the dispatcher goroutine reads/writes runningCounts to build exclude
	// lists and increment counts. Workers decrement under the lock after completion.
	runningMu     sync.Mutex
	runningCounts map[string]int

	// cancellations maps task ID to a cancel function for in-memory cancellation
	cancelMu      sync.Mutex
	cancellations map[TaskID]context.CancelFunc

	// warnedTypes tracks task types we've warned about missing handlers for
	warnedTypesMu sync.Mutex
	warnedTypes   map[string]bool

	// workCh distributes claimed tasks from the dispatcher to workers
	workCh chan *claimedWork
}

// claimedWork bundles a claimed task with its handler for worker execution.
type claimedWork struct {
	task    *Task
	handler *registeredHandler
}

// New creates a new Manager with the given store and options.
// It does not start workers; call Start to begin processing.
func New(store Store, opts Options) (*Manager, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: store must not be nil", ErrInvalidOptions)
	}
	opts = opts.withDefaults()

	return &Manager{
		store:         store,
		opts:          opts,
		registry:      newRegistry(),
		wake:          make(chan struct{}, 1),
		runningCounts: make(map[string]int),
		cancellations: make(map[TaskID]context.CancelFunc),
		warnedTypes:   make(map[string]bool),
		workCh:        make(chan *claimedWork),
	}, nil
}

// Start performs startup reconciliation and begins worker goroutines.
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	if m.started {
		m.mu.Unlock()
		return ErrAlreadyStarted
	}
	m.started = true
	m.mu.Unlock()

	runCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel

	now := m.opts.Clock.Now()
	if err := m.store.ReconcileStartup(runCtx, now); err != nil {
		cancel()
		m.mu.Lock()
		m.started = false
		m.mu.Unlock()
		return fmt.Errorf("startup reconciliation failed: %w", err)
	}
	m.opts.Logger.Info("startup reconciliation complete")

	// Start worker goroutines that consume from workCh
	for i := 0; i < m.opts.Workers; i++ {
		m.wg.Add(1)
		go m.worker(runCtx, i)
	}

	// Start the single dispatcher goroutine that claims tasks
	m.wg.Add(1)
	go m.dispatcher(runCtx)

	m.opts.Logger.Info("manager started", "workers", m.opts.Workers)
	m.signal()
	return nil
}

// Stop requests a graceful shutdown. It stops claiming new tasks and waits
// for running tasks to complete or the context to expire.
func (m *Manager) Stop(ctx context.Context) error {
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return ErrNotStarted
	}
	if m.closed {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	m.closed = true
	m.mu.Unlock()

	m.cancel()

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		m.opts.Logger.Info("manager stopped gracefully")
		return nil
	case <-ctx.Done():
		m.opts.Logger.Warn("manager shutdown context expired, some tasks may still be running")
		return ctx.Err()
	}
}

// Wait blocks until all worker goroutines have exited.
func (m *Manager) Wait() error {
	m.wg.Wait()
	return nil
}

// signal wakes up the dispatcher to check for work.
func (m *Manager) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// dispatcher is the single goroutine that claims tasks and distributes them to workers.
// This serialization ensures concurrency limits are correctly enforced because
// only the dispatcher touches runningCounts for incrementing, and it does so
// atomically with the saturated-types check.
func (m *Manager) dispatcher(ctx context.Context) {
	defer m.wg.Done()
	defer close(m.workCh)

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.wake:
			m.dispatchAvailable(ctx)
		case <-time.After(m.opts.PollInterval):
			m.dispatchAvailable(ctx)
		}
	}
}

// dispatchAvailable claims tasks one at a time and sends them to workers.
// Because this only runs in the single dispatcher goroutine, the
// saturatedTypes check + claim + runningCounts increment is serialized.
func (m *Manager) dispatchAvailable(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		// Build the exclude list under the lock
		m.runningMu.Lock()
		totalRunning := 0
		for _, c := range m.runningCounts {
			totalRunning += c
		}

		if totalRunning >= m.opts.Workers {
			m.runningMu.Unlock()
			return
		}

		excludeTypes := m.saturatedTypesLocked()
		m.runningMu.Unlock()

		now := m.opts.Clock.Now()
		task, err := m.store.ClaimNextRunnable(ctx, ClaimRequest{
			Now:          now,
			ExcludeTypes: excludeTypes,
		})
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			m.opts.Logger.Error("failed to claim task", "error", err)
			return
		}
		if task == nil {
			return
		}

		handler, ok := m.registry.get(task.Type)
		if !ok {
			m.warnMissingHandler(task.Type)
			_ = m.store.MarkError(ctx, task.ID, task.Version, now, TaskError{
				Message: "no handler registered for task type",
				Type:    "missing_handler",
				At:      now,
			})
			continue
		}

		// Increment running count BEFORE sending to worker.
		// This is safe because only the dispatcher goroutine increments.
		m.runningMu.Lock()
		m.runningCounts[task.Type]++
		m.runningMu.Unlock()

		m.opts.Logger.Info("task claimed",
			"task_id", task.ID,
			"task_type", task.Type,
			"attempt", task.Attempts,
			"priority", task.Priority,
		)

		// Send to a worker. This blocks if all workers are busy,
		// which naturally throttles the dispatcher.
		select {
		case m.workCh <- &claimedWork{task: task, handler: handler}:
		case <-ctx.Done():
			// Shutting down - decrement since we won't process it
			m.runningMu.Lock()
			m.runningCounts[task.Type]--
			m.runningMu.Unlock()
			return
		}
	}
}

// worker is the main loop for a single worker goroutine.
func (m *Manager) worker(ctx context.Context, id int) {
	defer m.wg.Done()
	m.opts.Logger.Debug("worker started", "worker_id", id)

	for work := range m.workCh {
		m.executeTask(ctx, work.task, work.handler)
		// Signal the dispatcher that we're free for more work
		m.signal()
	}

	m.opts.Logger.Debug("worker stopping", "worker_id", id)
}

// executeTask runs the handler for a claimed task and records the result.
func (m *Manager) executeTask(ctx context.Context, task *Task, handler *registeredHandler) {
	defer func() {
		m.runningMu.Lock()
		m.runningCounts[task.Type]--
		m.runningMu.Unlock()
	}()

	now := m.opts.Clock.Now()

	// Check if cancel was already requested before we even start
	if task.CancelRequested {
		_ = m.store.MarkCancelled(ctx, task.ID, task.Version, now, task.CancelReason)
		m.opts.Logger.Info("task cancelled before execution",
			"task_id", task.ID,
			"task_type", task.Type,
		)
		return
	}

	// Create execution context
	execCtx := ctx
	var execCancel context.CancelFunc

	if handler.opts.Timeout > 0 {
		execCtx, execCancel = context.WithTimeout(execCtx, handler.opts.Timeout)
	} else {
		execCtx, execCancel = context.WithCancel(execCtx)
	}
	defer execCancel()

	// Register cancellation function
	m.cancelMu.Lock()
	m.cancellations[task.ID] = execCancel
	m.cancelMu.Unlock()
	defer func() {
		m.cancelMu.Lock()
		delete(m.cancellations, task.ID)
		m.cancelMu.Unlock()
	}()

	// Decode payload
	payload, err := handler.decode(task.Payload)
	if err != nil {
		m.handleTaskError(ctx, task, handler, fmt.Errorf("payload decode failure: %w", err))
		return
	}

	// Run handler with panic recovery
	startTime := m.opts.Clock.Now()
	err = m.safeInvoke(execCtx, handler, payload)
	duration := m.opts.Clock.Now().Sub(startTime)

	now = m.opts.Clock.Now()

	if err != nil {
		// Check if this was a cancellation
		if execCtx.Err() == context.Canceled {
			_ = m.store.MarkCancelled(ctx, task.ID, task.Version, now, task.CancelReason)
			m.opts.Logger.Info("task cancelled",
				"task_id", task.ID,
				"task_type", task.Type,
				"duration_ms", duration.Milliseconds(),
			)
			return
		}

		m.opts.Logger.Error("task failed",
			"task_id", task.ID,
			"task_type", task.Type,
			"attempt", task.Attempts,
			"duration_ms", duration.Milliseconds(),
			"error", err,
		)
		m.handleTaskError(ctx, task, handler, err)
		return
	}

	// Success
	if err := m.store.MarkCompleted(ctx, task.ID, task.Version, now); err != nil {
		m.opts.Logger.Error("failed to mark task completed",
			"task_id", task.ID,
			"error", err,
		)
		return
	}

	m.opts.Logger.Info("task completed",
		"task_id", task.ID,
		"task_type", task.Type,
		"attempt", task.Attempts,
		"duration_ms", duration.Milliseconds(),
	)

	// Handle recurring task rescheduling
	if task.Recurrence != nil {
		m.rescheduleRecurring(ctx, task, now)
	}
}

// safeInvoke runs the handler and recovers from panics.
func (m *Manager) safeInvoke(ctx context.Context, handler *registeredHandler, payload any) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &panicError{value: r}
		}
	}()
	return handler.invoke(ctx, payload)
}

type panicError struct {
	value any
}

func (e *panicError) Error() string {
	return fmt.Sprintf("panic: %v", e.value)
}

// handleTaskError applies the failure policy and records the appropriate state.
func (m *Manager) handleTaskError(ctx context.Context, task *Task, handler *registeredHandler, err error) {
	now := m.opts.Clock.Now()
	decision := handler.opts.FailurePolicy(FailureContext{
		Task: *task,
		Err:  err,
		Now:  now,
	})

	taskErr := TaskError{
		Message: decision.ErrorMessage,
		Type:    decision.ErrorType,
		Details: decision.ErrorDetails,
		At:      now,
	}
	if taskErr.Message == "" {
		taskErr.Message = err.Error()
	}

	// Check if this was a panic
	if pe, ok := err.(*panicError); ok {
		taskErr.Type = "panic"
		taskErr.Message = fmt.Sprintf("%v", pe.value)
	}

	switch decision.Action {
	case FailureActionRetryAt:
		if decision.RetryAt == nil {
			// Fallback to error if no retry time
			_ = m.store.MarkError(ctx, task.ID, task.Version, now, taskErr)
			return
		}
		if err := m.store.Reschedule(ctx, task.ID, task.Version, *decision.RetryAt, now, &taskErr); err != nil {
			m.opts.Logger.Error("failed to reschedule task",
				"task_id", task.ID,
				"error", err,
			)
			return
		}
		m.opts.Logger.Info("task rescheduled",
			"task_id", task.ID,
			"task_type", task.Type,
			"retry_at", decision.RetryAt,
		)
		m.signal()

	case FailureActionCancel:
		_ = m.store.MarkCancelled(ctx, task.ID, task.Version, now, "cancelled by failure policy")

	default: // FailureActionError
		_ = m.store.MarkError(ctx, task.ID, task.Version, now, taskErr)
	}
}

// rescheduleRecurring computes the next occurrence for a recurring task and reschedules it.
func (m *Manager) rescheduleRecurring(ctx context.Context, task *Task, now time.Time) {
	spec, err := task.Recurrence.ToSpec()
	if err != nil {
		m.opts.Logger.Error("failed to parse recurrence spec",
			"task_id", task.ID,
			"error", err,
		)
		return
	}

	nextRun, err := spec.NextOccurrence(now)
	if err != nil {
		m.opts.Logger.Error("failed to compute next occurrence",
			"task_id", task.ID,
			"error", err,
		)
		return
	}

	// MarkCompleted already bumped the version by 1, so use task.Version+1
	if err := m.store.RescheduleRecurring(ctx, task.ID, task.Version+1, nextRun, now); err != nil {
		m.opts.Logger.Error("failed to reschedule recurring task",
			"task_id", task.ID,
			"error", err,
		)
		return
	}

	m.opts.Logger.Info("recurring task rescheduled",
		"task_id", task.ID,
		"task_type", task.Type,
		"next_run_at", nextRun,
	)
	m.signal()
}

// saturatedTypesLocked returns task types that have reached their concurrency limit.
// Caller must hold runningMu.
func (m *Manager) saturatedTypesLocked() []string {
	var saturated []string
	for taskType, count := range m.runningCounts {
		handler, ok := m.registry.get(taskType)
		if ok && count >= handler.opts.MaxConcurrent {
			saturated = append(saturated, taskType)
		}
	}
	return saturated
}

// warnMissingHandler logs a warning about a missing handler, at most once per type.
func (m *Manager) warnMissingHandler(taskType string) {
	m.warnedTypesMu.Lock()
	defer m.warnedTypesMu.Unlock()
	if !m.warnedTypes[taskType] {
		m.warnedTypes[taskType] = true
		m.opts.Logger.Warn("no handler registered for task type",
			"task_type", taskType,
		)
	}
}

// cancelRunningTask cancels the in-memory context for a running task if it exists.
func (m *Manager) cancelRunningTask(id TaskID) {
	m.cancelMu.Lock()
	defer m.cancelMu.Unlock()
	if cancel, ok := m.cancellations[id]; ok {
		cancel()
	}
}
