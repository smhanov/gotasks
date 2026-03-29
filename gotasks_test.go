package gotasks_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/smhanov/gotasks"
	"github.com/smhanov/gotasks/sqlxstore"

	"github.com/jmoiron/sqlx"
	_ "github.com/mattn/go-sqlite3"
)

// testClock is a controllable clock for testing.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{t: t.UTC()}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t.UTC()
}

// setupTestDB creates a fresh in-memory SQLite database and runs migrations.
func setupTestDB(t *testing.T) *sqlx.DB {
	t.Helper()
	db, err := sqlx.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	// SQLite needs this for concurrent access
	db.SetMaxOpenConns(1)
	if err := sqlxstore.Migrate(context.Background(), db, sqlxstore.DialectSQLite, sqlxstore.Options{}); err != nil {
		t.Fatalf("migration failed: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// setupTestManager creates a Manager with SQLite store and test clock.
func setupTestManager(t *testing.T, clock *testClock, workers int) (*gotasks.Manager, *sqlxstore.Store) {
	t.Helper()
	db := setupTestDB(t)
	store, err := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	mgr, err := gotasks.New(store, gotasks.Options{
		Workers:      workers,
		PollInterval: 50 * time.Millisecond,
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}
	return mgr, store
}

// --- Payload types for testing ---

type EmailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

type ReportPayload struct {
	ReportID string `json:"report_id"`
	Format   string `json:"format"`
}

// ==========================================================================
// Core tests
// ==========================================================================

func TestRegisterHandlerSuccess(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 1)

	err := gotasks.Register(mgr, "email.send", func(ctx context.Context, p EmailPayload) error {
		return nil
	}, gotasks.HandlerOptions{})

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

func TestRegisterDuplicateFailure(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 1)

	err := gotasks.Register(mgr, "email.send", func(ctx context.Context, p EmailPayload) error {
		return nil
	}, gotasks.HandlerOptions{})
	if err != nil {
		t.Fatalf("first register failed: %v", err)
	}

	err = gotasks.Register(mgr, "email.send", func(ctx context.Context, p EmailPayload) error {
		return nil
	}, gotasks.HandlerOptions{})
	if !errors.Is(err, gotasks.ErrDuplicateTaskType) {
		t.Fatalf("expected ErrDuplicateTaskType, got: %v", err)
	}
}

func TestEnqueueImmediateTask(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 2)

	var executed atomic.Bool
	gotasks.MustRegister(mgr, "test.immediate", func(ctx context.Context, p EmailPayload) error {
		executed.Store(true)
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	id, err := gotasks.EnqueueNow(ctx, mgr, "test.immediate", EmailPayload{
		To: "test@example.com", Subject: "Hello", Body: "World",
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if id == "" {
		t.Fatal("expected non-empty task ID")
	}

	// Wait for execution
	deadline := time.After(2 * time.Second)
	for !executed.Load() {
		select {
		case <-deadline:
			t.Fatal("task was not executed within deadline")
		case <-time.After(10 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := mgr.Stop(shutdownCtx); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
}

func TestEnqueueDelayedTask(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 2)

	var executed atomic.Bool
	gotasks.MustRegister(mgr, "test.delayed", func(ctx context.Context, p EmailPayload) error {
		executed.Store(true)
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	_, err := gotasks.EnqueueAfter(ctx, mgr, "test.delayed", EmailPayload{
		To: "test@example.com", Subject: "Later", Body: "Content",
	}, 1*time.Hour)
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	// Should NOT execute yet
	time.Sleep(200 * time.Millisecond)
	if executed.Load() {
		t.Fatal("delayed task should not have executed yet")
	}

	// Advance clock past the delay
	clock.Advance(2 * time.Hour)

	// Wait for execution
	deadline := time.After(2 * time.Second)
	for !executed.Load() {
		select {
		case <-deadline:
			t.Fatal("delayed task was not executed after clock advance")
		case <-time.After(10 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestDeleteCompletedTask(t *testing.T) {
	clock := newTestClock(time.Now())
	db := setupTestDB(t)
	store, err := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	mgr, err := gotasks.New(store, gotasks.Options{
		Workers:      1,
		PollInterval: 50 * time.Millisecond,
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	gotasks.MustRegister(mgr, "test.delete", func(ctx context.Context, p EmailPayload) error {
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = mgr.Stop(shutdownCtx)
	}()

	id, err := gotasks.EnqueueNow(ctx, mgr, "test.delete", EmailPayload{To: "delete@example.com"})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	deadline := time.After(2 * time.Second)
	for {
		var status string
		err := db.GetContext(ctx, &status, "SELECT status FROM gotasks WHERE id = ?", string(id))
		if err == nil && status == string(gotasks.StatusCompleted) {
			break
		}

		select {
		case <-deadline:
			t.Fatalf("task did not complete, last error: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}

	if err := gotasks.Delete(ctx, mgr, id); err != nil {
		t.Fatalf("delete failed: %v", err)
	}

	var count int
	if err := db.GetContext(ctx, &count, "SELECT COUNT(*) FROM gotasks WHERE id = ?", string(id)); err != nil {
		t.Fatalf("count failed: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected task row to be deleted, got count=%d", count)
	}

	if err := gotasks.Delete(ctx, mgr, id); !errors.Is(err, gotasks.ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound after delete, got %v", err)
	}
}

func TestDeleteNonTerminalTaskFails(t *testing.T) {
	clock := newTestClock(time.Now())
	db := setupTestDB(t)
	store, err := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	createdAt := clock.Now()
	task, err := store.Insert(context.Background(), gotasks.NewTaskRecord{
		ID:        gotasks.TaskID("task_non_terminal"),
		Type:      "test.pending",
		Payload:   json.RawMessage(`{"ok":true}`),
		Status:    gotasks.StatusQueued,
		CreatedAt: createdAt,
	})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}

	mgr, err := gotasks.New(store, gotasks.Options{Clock: clock})
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	err = gotasks.Delete(context.Background(), mgr, task.ID)
	if !errors.Is(err, gotasks.ErrTaskNotTerminal) {
		t.Fatalf("expected ErrTaskNotTerminal, got %v", err)
	}

	var status string
	if err := db.GetContext(context.Background(), &status, "SELECT status FROM gotasks WHERE id = ?", string(task.ID)); err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if status != string(gotasks.StatusQueued) {
		t.Fatalf("expected queued task to remain, got %s", status)
	}
}

func TestDeleteTerminalTaskWithinTransaction(t *testing.T) {
	clock := newTestClock(time.Now())
	db := setupTestDB(t)
	store, err := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	createdAt := clock.Now()
	task, err := store.Insert(context.Background(), gotasks.NewTaskRecord{
		ID:        gotasks.TaskID("task_tx_delete"),
		Type:      "test.tx",
		Payload:   json.RawMessage(`{"ok":true}`),
		Status:    gotasks.StatusQueued,
		CreatedAt: createdAt,
	})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	if err := store.MarkCompleted(context.Background(), task.ID, task.Version, createdAt.Add(time.Second)); err != nil {
		t.Fatalf("mark completed failed: %v", err)
	}

	tx, err := db.BeginTxx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin tx failed: %v", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(context.Background(), `CREATE TABLE IF NOT EXISTS app_cleanup (task_id TEXT PRIMARY KEY)`); err != nil {
		t.Fatalf("create app_cleanup failed: %v", err)
	}
	if _, err := tx.ExecContext(context.Background(), `INSERT INTO app_cleanup (task_id) VALUES (?)`, string(task.ID)); err != nil {
		t.Fatalf("insert app_cleanup failed: %v", err)
	}

	if err := store.DeleteTerminalTx(context.Background(), tx, task.ID); err != nil {
		t.Fatalf("DeleteTerminalTx failed: %v", err)
	}
	if _, err := tx.ExecContext(context.Background(), `DELETE FROM app_cleanup WHERE task_id = ?`, string(task.ID)); err != nil {
		t.Fatalf("delete app_cleanup failed: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit failed: %v", err)
	}

	var taskCount int
	if err := db.GetContext(context.Background(), &taskCount, `SELECT COUNT(*) FROM gotasks WHERE id = ?`, string(task.ID)); err != nil {
		t.Fatalf("count task failed: %v", err)
	}
	if taskCount != 0 {
		t.Fatalf("expected task row to be deleted, got %d", taskCount)
	}

	var cleanupCount int
	if err := db.GetContext(context.Background(), &cleanupCount, `SELECT COUNT(*) FROM app_cleanup WHERE task_id = ?`, string(task.ID)); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			cleanupCount = 0
		} else {
			t.Fatalf("count cleanup failed: %v", err)
		}
	}
	if cleanupCount != 0 {
		t.Fatalf("expected cleanup row to be deleted, got %d", cleanupCount)
	}
}

func TestEnqueueUnknownType(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 1)

	ctx := context.Background()
	_, err := gotasks.EnqueueNow(ctx, mgr, "nonexistent.type", EmailPayload{})
	if !errors.Is(err, gotasks.ErrUnknownTaskType) {
		t.Fatalf("expected ErrUnknownTaskType, got: %v", err)
	}
}

func TestPayloadRoundTrip(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 2)

	var received EmailPayload
	var mu sync.Mutex
	gotasks.MustRegister(mgr, "test.payload", func(ctx context.Context, p EmailPayload) error {
		mu.Lock()
		received = p
		mu.Unlock()
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	original := EmailPayload{To: "test@example.com", Subject: "Test Subject", Body: "Test Body"}
	_, err := gotasks.EnqueueNow(ctx, mgr, "test.payload", original)
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		got := received
		mu.Unlock()
		if got.To != "" {
			if got != original {
				t.Fatalf("payload mismatch: got %+v, want %+v", got, original)
			}
			break
		}
		select {
		case <-deadline:
			t.Fatal("task was not executed within deadline")
		case <-time.After(10 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestConcurrencyLimit(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 8)

	var peak atomic.Int32
	var current atomic.Int32
	var completed atomic.Int32

	gotasks.MustRegister(mgr, "test.limited", func(ctx context.Context, p EmailPayload) error {
		val := current.Add(1)
		// Track peak
		for {
			old := peak.Load()
			if val <= old || peak.CompareAndSwap(old, val) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		current.Add(-1)
		completed.Add(1)
		return nil
	}, gotasks.HandlerOptions{MaxConcurrent: 2})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	// Enqueue 10 tasks
	for i := 0; i < 10; i++ {
		_, err := gotasks.EnqueueNow(ctx, mgr, "test.limited", EmailPayload{
			To: fmt.Sprintf("test%d@example.com", i),
		})
		if err != nil {
			t.Fatalf("enqueue failed: %v", err)
		}
	}

	// Wait for all to complete
	deadline := time.After(10 * time.Second)
	for completed.Load() < 10 {
		select {
		case <-deadline:
			t.Fatalf("not all tasks completed, got %d/10", completed.Load())
		case <-time.After(10 * time.Millisecond):
		}
	}

	if p := peak.Load(); p > 2 {
		t.Fatalf("concurrency limit breached: peak was %d, max should be 2", p)
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestCancelQueuedTask(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 1)

	var executed atomic.Bool
	gotasks.MustRegister(mgr, "test.cancel_queued", func(ctx context.Context, p EmailPayload) error {
		executed.Store(true)
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	// Enqueue but don't start the manager yet (task stays in queued)
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	// Enqueue a delayed task so it won't be picked up immediately
	id, err := gotasks.EnqueueAfter(ctx, mgr, "test.cancel_queued", EmailPayload{
		To: "cancel@example.com",
	}, 1*time.Hour)
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	// Cancel it
	if err := gotasks.Cancel(ctx, mgr, id, "testing cancellation"); err != nil {
		t.Fatalf("cancel failed: %v", err)
	}

	// Advance clock and wait - task should NOT execute
	clock.Advance(2 * time.Hour)
	time.Sleep(300 * time.Millisecond)

	if executed.Load() {
		t.Fatal("cancelled task should not have executed")
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestCancelRunningTask(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 2)

	started := make(chan struct{})
	gotasks.MustRegister(mgr, "test.cancel_running", func(ctx context.Context, p EmailPayload) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	id, err := gotasks.EnqueueNow(ctx, mgr, "test.cancel_running", EmailPayload{
		To: "cancel@example.com",
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	// Wait for the handler to start
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	// Cancel while running
	if err := gotasks.Cancel(ctx, mgr, id, "cancel during execution"); err != nil {
		t.Fatalf("cancel failed: %v", err)
	}

	// Wait for it to finish
	time.Sleep(500 * time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestHandlerTimeout(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 2)

	var timedOut atomic.Bool
	gotasks.MustRegister(mgr, "test.timeout", func(ctx context.Context, p EmailPayload) error {
		select {
		case <-ctx.Done():
			timedOut.Store(true)
			return ctx.Err()
		case <-time.After(10 * time.Second):
			return nil
		}
	}, gotasks.HandlerOptions{
		Timeout: 200 * time.Millisecond,
	})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	_, err := gotasks.EnqueueNow(ctx, mgr, "test.timeout", EmailPayload{
		To: "timeout@example.com",
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	deadline := time.After(3 * time.Second)
	for !timedOut.Load() {
		select {
		case <-deadline:
			t.Fatal("handler did not time out")
		case <-time.After(10 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestPanicRecovery(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 2)

	var recovered atomic.Bool
	// Register a second handler to verify the runner continues working after a panic
	gotasks.MustRegister(mgr, "test.panic", func(ctx context.Context, p EmailPayload) error {
		panic("test panic!")
	}, gotasks.HandlerOptions{})

	gotasks.MustRegister(mgr, "test.after_panic", func(ctx context.Context, p EmailPayload) error {
		recovered.Store(true)
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	_, err := gotasks.EnqueueNow(ctx, mgr, "test.panic", EmailPayload{To: "panic@example.com"})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	_, err = gotasks.EnqueueNow(ctx, mgr, "test.after_panic", EmailPayload{To: "recovery@example.com"})
	if err != nil {
		t.Fatalf("enqueue after panic failed: %v", err)
	}

	deadline := time.After(3 * time.Second)
	for !recovered.Load() {
		select {
		case <-deadline:
			t.Fatal("runner did not recover from panic")
		case <-time.After(10 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestGracefulShutdown(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 2)

	started := make(chan struct{})
	finished := make(chan struct{})
	gotasks.MustRegister(mgr, "test.shutdown", func(ctx context.Context, p EmailPayload) error {
		close(started)
		select {
		case <-ctx.Done():
			close(finished)
			return ctx.Err()
		case <-time.After(5 * time.Second):
			close(finished)
			return nil
		}
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	_, err := gotasks.EnqueueNow(ctx, mgr, "test.shutdown", EmailPayload{To: "shutdown@example.com"})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	// Stop with a short timeout - should cancel the context
	shutdownCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	mgr.Stop(shutdownCtx)

	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not finish after shutdown")
	}
}

func TestStartupReconciliation(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	clock := newTestClock(time.Now())

	// Insert a task directly in "running" state to simulate crash
	_, err := db.Exec(
		"INSERT INTO gotasks (id, type, status, priority, payload_json, attempts, created_at, updated_at, version, cancel_requested) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		"TEST-RUNNING-001", "test.reconcile", "running", 0, `{"to":"test@example.com"}`, 1,
		clock.Now(), clock.Now(), 1, false,
	)
	if err != nil {
		t.Fatalf("failed to insert test task: %v", err)
	}

	// Create manager - Start will run reconciliation
	var executed atomic.Bool
	mgr, err := gotasks.New(store, gotasks.Options{
		Workers:      2,
		PollInterval: 50 * time.Millisecond,
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("failed to create manager: %v", err)
	}

	gotasks.MustRegister(mgr, "test.reconcile", func(ctx context.Context, p EmailPayload) error {
		executed.Store(true)
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	// The reconciled task should be re-executed
	deadline := time.After(3 * time.Second)
	for !executed.Load() {
		select {
		case <-deadline:
			t.Fatal("reconciled task was not re-executed")
		case <-time.After(10 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

// ==========================================================================
// Failure policy tests
// ==========================================================================

func TestDefaultErrorTransition(t *testing.T) {
	policy := gotasks.StopOnError()
	decision := policy(gotasks.FailureContext{
		Task: gotasks.Task{Attempts: 1},
		Err:  errors.New("test error"),
		Now:  time.Now(),
	})
	if decision.Action != gotasks.FailureActionError {
		t.Fatalf("expected error action, got: %s", decision.Action)
	}
	if decision.ErrorMessage != "test error" {
		t.Fatalf("expected 'test error', got: %s", decision.ErrorMessage)
	}
}

func TestFixedDelayRetry(t *testing.T) {
	delay := 5 * time.Second
	policy := gotasks.RetryFixedDelay(delay, 3)
	now := time.Now()

	// Attempt 1 - should retry
	decision := policy(gotasks.FailureContext{
		Task: gotasks.Task{Attempts: 1},
		Err:  errors.New("fail"),
		Now:  now,
	})
	if decision.Action != gotasks.FailureActionRetryAt {
		t.Fatalf("expected retry, got: %s", decision.Action)
	}
	if decision.RetryAt == nil {
		t.Fatal("expected non-nil RetryAt")
	}
	expectedRetry := now.Add(delay)
	if !decision.RetryAt.Equal(expectedRetry) {
		t.Fatalf("expected retry at %v, got %v", expectedRetry, *decision.RetryAt)
	}

	// Attempt 3 (max) - should error
	decision = policy(gotasks.FailureContext{
		Task: gotasks.Task{Attempts: 3},
		Err:  errors.New("fail"),
		Now:  now,
	})
	if decision.Action != gotasks.FailureActionError {
		t.Fatalf("expected error at max attempts, got: %s", decision.Action)
	}
}

func TestExponentialBackoffRetry(t *testing.T) {
	base := 1 * time.Second
	maxDelay := 30 * time.Second
	policy := gotasks.RetryExponentialBackoff(base, maxDelay, 5)
	now := time.Now()

	// Attempt 1: delay = 1s * 2^0 = 1s
	d1 := policy(gotasks.FailureContext{Task: gotasks.Task{Attempts: 1}, Err: errors.New("fail"), Now: now})
	if d1.Action != gotasks.FailureActionRetryAt {
		t.Fatalf("expected retry, got: %s", d1.Action)
	}
	expected1 := now.Add(1 * time.Second)
	if !d1.RetryAt.Equal(expected1) {
		t.Fatalf("attempt 1: expected %v, got %v", expected1, *d1.RetryAt)
	}

	// Attempt 3: delay = 1s * 2^2 = 4s
	d3 := policy(gotasks.FailureContext{Task: gotasks.Task{Attempts: 3}, Err: errors.New("fail"), Now: now})
	expected3 := now.Add(4 * time.Second)
	if !d3.RetryAt.Equal(expected3) {
		t.Fatalf("attempt 3: expected %v, got %v", expected3, *d3.RetryAt)
	}

	// Max attempts exceeded
	d5 := policy(gotasks.FailureContext{Task: gotasks.Task{Attempts: 5}, Err: errors.New("fail"), Now: now})
	if d5.Action != gotasks.FailureActionError {
		t.Fatalf("expected error at max attempts, got: %s", d5.Action)
	}
}

func TestRetryWithJitter(t *testing.T) {
	policy := gotasks.RetryWithJitter(1*time.Second, 30*time.Second, 5, 0.5)
	now := time.Now()

	decision := policy(gotasks.FailureContext{Task: gotasks.Task{Attempts: 1}, Err: errors.New("fail"), Now: now})
	if decision.Action != gotasks.FailureActionRetryAt {
		t.Fatalf("expected retry, got: %s", decision.Action)
	}
	if decision.RetryAt == nil {
		t.Fatal("expected non-nil RetryAt")
	}
	// With jitter of ±50% of 1s, retry should be between 0.5s and 1.5s
	diff := decision.RetryAt.Sub(now)
	if diff < 500*time.Millisecond || diff > 1500*time.Millisecond {
		t.Fatalf("jitter out of range: got %v", diff)
	}
}

func TestRetryExhaustionToError(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 2)

	var attempts atomic.Int32
	gotasks.MustRegister(mgr, "test.exhaust", func(ctx context.Context, p EmailPayload) error {
		attempts.Add(1)
		return errors.New("always fail")
	}, gotasks.HandlerOptions{
		FailurePolicy: gotasks.RetryFixedDelay(50*time.Millisecond, 3),
	})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	_, err := gotasks.EnqueueNow(ctx, mgr, "test.exhaust", EmailPayload{To: "exhaust@example.com"})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	// Let it run through retries
	deadline := time.After(5 * time.Second)
	for {
		a := attempts.Load()
		if a >= 3 {
			break
		}
		// Advance clock to trigger scheduled retries
		clock.Advance(1 * time.Second)
		select {
		case <-deadline:
			t.Fatalf("retry exhaustion timeout, got %d attempts", attempts.Load())
		case <-time.After(100 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

// ==========================================================================
// SQL Store tests
// ==========================================================================

func TestSQLStoreMigration(t *testing.T) {
	db := setupTestDB(t) // This already runs migration
	// Verify table exists
	var count int
	err := db.Get(&count, "SELECT COUNT(*) FROM gotasks")
	if err != nil {
		t.Fatalf("table should exist after migration: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected empty table, got %d rows", count)
	}
}

func TestSQLStoreIdempotentMigration(t *testing.T) {
	db, err := sqlx.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	ctx := context.Background()
	// Run migration twice - should not error
	if err := sqlxstore.Migrate(ctx, db, sqlxstore.DialectSQLite, sqlxstore.Options{}); err != nil {
		t.Fatalf("first migration failed: %v", err)
	}
	if err := sqlxstore.Migrate(ctx, db, sqlxstore.DialectSQLite, sqlxstore.Options{}); err != nil {
		t.Fatalf("second migration should be idempotent: %v", err)
	}
}

func TestSQLStoreInsertAndClaim(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	task, err := store.Insert(ctx, gotasks.NewTaskRecord{
		ID:        "TEST001",
		Type:      "email.send",
		Payload:   payload,
		Priority:  5,
		Status:    gotasks.StatusQueued,
		CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	if task.ID != "TEST001" {
		t.Fatalf("expected ID TEST001, got %s", task.ID)
	}

	// Claim the task
	claimed, err := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	if err != nil {
		t.Fatalf("claim failed: %v", err)
	}
	if claimed == nil {
		t.Fatal("expected a claimed task")
	}
	if claimed.ID != "TEST001" {
		t.Fatalf("expected claimed task TEST001, got %s", claimed.ID)
	}
	if claimed.Status != gotasks.StatusRunning {
		t.Fatalf("expected running status, got %s", claimed.Status)
	}
	if claimed.Attempts != 1 {
		t.Fatalf("expected attempts=1, got %d", claimed.Attempts)
	}
}

func TestSQLStoreClaimOrdering(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})

	// Insert tasks with different priorities
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "LOW001", Type: "email.send", Payload: payload, Priority: 1, Status: gotasks.StatusQueued, CreatedAt: now,
	})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "HIGH001", Type: "email.send", Payload: payload, Priority: 10, Status: gotasks.StatusQueued, CreatedAt: now,
	})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "MED001", Type: "email.send", Payload: payload, Priority: 5, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	// Highest priority should be claimed first
	t1, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	if t1.ID != "HIGH001" {
		t.Fatalf("expected HIGH001 first, got %s", t1.ID)
	}

	t2, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	if t2.ID != "MED001" {
		t.Fatalf("expected MED001 second, got %s", t2.ID)
	}

	t3, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	if t3.ID != "LOW001" {
		t.Fatalf("expected LOW001 third, got %s", t3.ID)
	}

	// No more tasks
	t4, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	if t4 != nil {
		t.Fatal("expected nil when no tasks available")
	}
}

func TestSQLStoreConcurrentClaimsNoDuplicates(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})

	// Insert one task
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "SINGLE001", Type: "email.send", Payload: payload, Priority: 0, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	// Try to claim from multiple goroutines
	var claimed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task, err := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
			if err != nil && !errors.Is(err, gotasks.ErrStoreConflict) {
				return
			}
			if task != nil {
				claimed.Add(1)
			}
		}()
	}
	wg.Wait()

	if c := claimed.Load(); c != 1 {
		t.Fatalf("expected exactly 1 claim, got %d", c)
	}
}

func TestSQLStoreMarkCompleted(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "COMP001", Type: "email.send", Payload: payload, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	claimed, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	err := store.MarkCompleted(ctx, claimed.ID, claimed.Version, now)
	if err != nil {
		t.Fatalf("mark completed failed: %v", err)
	}

	// Verify it's completed in DB
	var status string
	db.Get(&status, "SELECT status FROM gotasks WHERE id = ?", string(claimed.ID))
	if status != string(gotasks.StatusCompleted) {
		t.Fatalf("expected completed, got %s", status)
	}
}

func TestSQLStoreMarkError(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "ERR001", Type: "email.send", Payload: payload, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	claimed, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	err := store.MarkError(ctx, claimed.ID, claimed.Version, now, gotasks.TaskError{
		Message: "something went wrong",
		Type:    "runtime_error",
		Details: "stack trace here",
		At:      now,
	})
	if err != nil {
		t.Fatalf("mark error failed: %v", err)
	}

	var status, errMsg string
	db.Get(&status, "SELECT status FROM gotasks WHERE id = ?", string(claimed.ID))
	db.Get(&errMsg, "SELECT last_error_message FROM gotasks WHERE id = ?", string(claimed.ID))
	if status != string(gotasks.StatusError) {
		t.Fatalf("expected error status, got %s", status)
	}
	if errMsg != "something went wrong" {
		t.Fatalf("expected error message, got %s", errMsg)
	}
}

func TestSQLStoreReschedule(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "RESCHED001", Type: "email.send", Payload: payload, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	claimed, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	nextRun := now.Add(5 * time.Minute)
	err := store.Reschedule(ctx, claimed.ID, claimed.Version, nextRun, now, &gotasks.TaskError{
		Message: "temporary failure",
		At:      now,
	})
	if err != nil {
		t.Fatalf("reschedule failed: %v", err)
	}

	var status string
	db.Get(&status, "SELECT status FROM gotasks WHERE id = ?", string(claimed.ID))
	if status != string(gotasks.StatusScheduled) {
		t.Fatalf("expected scheduled, got %s", status)
	}
}

func TestSQLStoreCancelRequest(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "CANCEL001", Type: "email.send", Payload: payload, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	// Cancel a queued task
	task, err := store.RequestCancel(ctx, "CANCEL001", now, "user requested")
	if err != nil {
		t.Fatalf("cancel request failed: %v", err)
	}
	if task.Status != gotasks.StatusCancelled {
		t.Fatalf("expected cancelled, got %s", task.Status)
	}
	if !task.CancelRequested {
		t.Fatal("expected cancel_requested=true")
	}
}

func TestSQLStoreReconciliation(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	// Insert a "running" task to simulate crash
	_, err := db.Exec(
		"INSERT INTO gotasks (id, type, status, priority, payload_json, attempts, created_at, updated_at, version, cancel_requested) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		"CRASH001", "email.send", "running", 0, `{"to":"test@example.com"}`, 1, now, now, 1, false,
	)
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}

	if err := store.ReconcileStartup(ctx, now); err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var status string
	db.Get(&status, "SELECT status FROM gotasks WHERE id = 'CRASH001'")
	if status != string(gotasks.StatusQueued) {
		t.Fatalf("expected queued after reconciliation, got %s", status)
	}
}

func TestSQLStoreOptimisticConcurrency(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "OCC001", Type: "email.send", Payload: payload, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	claimed, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})

	// Complete with the correct version
	err := store.MarkCompleted(ctx, claimed.ID, claimed.Version, now)
	if err != nil {
		t.Fatalf("mark completed failed: %v", err)
	}

	// Try to complete again with old version
	err = store.MarkCompleted(ctx, claimed.ID, claimed.Version, now)
	if !errors.Is(err, gotasks.ErrStoreConflict) {
		t.Fatalf("expected ErrStoreConflict, got: %v", err)
	}
}

func TestSQLStoreExcludeTypes(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "EX001", Type: "email.send", Payload: payload, Priority: 10, Status: gotasks.StatusQueued, CreatedAt: now,
	})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "EX002", Type: "report.generate", Payload: payload, Priority: 5, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	// Exclude email.send - should get report.generate
	claimed, err := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{
		Now:          now,
		ExcludeTypes: []string{"email.send"},
	})
	if err != nil {
		t.Fatalf("claim failed: %v", err)
	}
	if claimed == nil {
		t.Fatal("expected a task")
	}
	if claimed.Type != "report.generate" {
		t.Fatalf("expected report.generate, got %s", claimed.Type)
	}
}

func TestSQLStoreScheduledTask(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	futureTime := now.Add(1 * time.Hour)
	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "SCHED001", Type: "email.send", Payload: payload, Status: gotasks.StatusScheduled, RunAt: &futureTime, CreatedAt: now,
	})

	// Should not be claimable now
	claimed, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	if claimed != nil {
		t.Fatal("scheduled task should not be claimable before run_at")
	}

	// Should be claimable after run_at
	afterTime := now.Add(2 * time.Hour)
	claimed, _ = store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: afterTime})
	if claimed == nil {
		t.Fatal("scheduled task should be claimable after run_at")
	}
	if claimed.ID != "SCHED001" {
		t.Fatalf("expected SCHED001, got %s", claimed.ID)
	}
}

func TestSQLStoreCancelTerminalTaskFails(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "TERM001", Type: "email.send", Payload: payload, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	claimed, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	store.MarkCompleted(ctx, claimed.ID, claimed.Version, now)

	_, err := store.RequestCancel(ctx, "TERM001", now, "too late")
	if !errors.Is(err, gotasks.ErrTaskAlreadyTerminal) {
		t.Fatalf("expected ErrTaskAlreadyTerminal, got: %v", err)
	}
}

func TestSQLStoreCancelNotFoundTask(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	_, err := store.RequestCancel(ctx, "NONEXISTENT", now, "not here")
	if !errors.Is(err, gotasks.ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound, got: %v", err)
	}
}

func TestSQLStoreMetadata(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	meta := map[string]string{"tenant_id": "abc123", "request_id": "req-456"}
	task, err := store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "META001", Type: "email.send", Payload: payload, Status: gotasks.StatusQueued,
		Metadata: meta, CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	if task.Metadata["tenant_id"] != "abc123" {
		t.Fatalf("metadata mismatch on insert return")
	}

	// Claim and verify metadata comes back
	claimed, err := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	if err != nil {
		t.Fatalf("claim failed: %v", err)
	}
	if claimed.Metadata["tenant_id"] != "abc123" || claimed.Metadata["request_id"] != "req-456" {
		t.Fatalf("metadata not preserved through claim: %+v", claimed.Metadata)
	}
}

func TestSQLStoreRescheduleRecurring(t *testing.T) {
	db := setupTestDB(t)
	store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
	ctx := context.Background()
	now := time.Now().UTC()

	payload, _ := json.Marshal(EmailPayload{To: "test@example.com"})
	store.Insert(ctx, gotasks.NewTaskRecord{
		ID: "RECUR001", Type: "email.send", Payload: payload, Status: gotasks.StatusQueued, CreatedAt: now,
	})

	claimed, _ := store.ClaimNextRunnable(ctx, gotasks.ClaimRequest{Now: now})
	store.MarkCompleted(ctx, claimed.ID, claimed.Version, now)

	// Reschedule recurring
	nextRun := now.Add(1 * time.Hour)
	err := store.RescheduleRecurring(ctx, claimed.ID, claimed.Version+1, nextRun, now)
	if err != nil {
		t.Fatalf("reschedule recurring failed: %v", err)
	}

	var status string
	var attempts int
	db.Get(&status, "SELECT status FROM gotasks WHERE id = 'RECUR001'")
	db.Get(&attempts, "SELECT attempts FROM gotasks WHERE id = 'RECUR001'")
	if status != string(gotasks.StatusScheduled) {
		t.Fatalf("expected scheduled, got %s", status)
	}
	if attempts != 0 {
		t.Fatalf("expected attempts reset to 0, got %d", attempts)
	}
}

// ==========================================================================
// Recurrence tests
// ==========================================================================

func TestIntervalRecurrence(t *testing.T) {
	rec := gotasks.IntervalRecurrence{
		Every: 1 * time.Hour,
	}

	now := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)
	next, err := rec.NextOccurrence(now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := now.Add(1 * time.Hour)
	if !next.Equal(expected) {
		t.Fatalf("expected %v, got %v", expected, next)
	}
}

func TestIntervalRecurrenceWithAnchor(t *testing.T) {
	anchor := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	rec := gotasks.IntervalRecurrence{
		Every:    6 * time.Hour,
		AnchorAt: &anchor,
	}

	// After 7 hours, next should be at 12 hours
	after := time.Date(2025, 1, 1, 7, 0, 0, 0, time.UTC)
	next, err := rec.NextOccurrence(after)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)
	if !next.Equal(expected) {
		t.Fatalf("expected %v, got %v", expected, next)
	}
}

func TestCronRecurrence(t *testing.T) {
	rec := gotasks.CronRecurrence{
		Expr: "0 * * * *", // Every hour
	}

	now := time.Date(2025, 1, 1, 12, 30, 0, 0, time.UTC)
	next, err := rec.NextOccurrence(now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := time.Date(2025, 1, 1, 13, 0, 0, 0, time.UTC)
	if !next.Equal(expected) {
		t.Fatalf("expected %v, got %v", expected, next)
	}
}

func TestCronRecurrenceInvalidExpr(t *testing.T) {
	rec := gotasks.CronRecurrence{
		Expr: "invalid cron",
	}

	_, err := rec.NextOccurrence(time.Now())
	if err == nil {
		t.Fatal("expected error for invalid cron expression")
	}
}

func TestStoredRecurrenceRoundTrip(t *testing.T) {
	original := gotasks.IntervalRecurrence{
		Every:   30 * time.Minute,
		CatchUp: true,
	}

	stored, err := original.ToStored()
	if err != nil {
		t.Fatalf("ToStored failed: %v", err)
	}
	if stored.Kind != "interval" {
		t.Fatalf("expected kind 'interval', got %q", stored.Kind)
	}

	spec, err := stored.ToSpec()
	if err != nil {
		t.Fatalf("ToSpec failed: %v", err)
	}

	restored, ok := spec.(gotasks.IntervalRecurrence)
	if !ok {
		t.Fatal("expected IntervalRecurrence type")
	}
	if restored.Every != original.Every {
		t.Fatalf("expected every=%v, got %v", original.Every, restored.Every)
	}
	if restored.CatchUp != original.CatchUp {
		t.Fatalf("expected catchup=%v, got %v", original.CatchUp, restored.CatchUp)
	}
}

func TestCronRecurrenceRoundTrip(t *testing.T) {
	original := gotasks.CronRecurrence{
		Expr:     "*/5 * * * *",
		Timezone: "America/New_York",
		CatchUp:  false,
	}

	stored, err := original.ToStored()
	if err != nil {
		t.Fatalf("ToStored failed: %v", err)
	}

	spec, err := stored.ToSpec()
	if err != nil {
		t.Fatalf("ToSpec failed: %v", err)
	}

	restored, ok := spec.(gotasks.CronRecurrence)
	if !ok {
		t.Fatal("expected CronRecurrence type")
	}
	if restored.Expr != original.Expr {
		t.Fatalf("cron expr mismatch: got %q, want %q", restored.Expr, original.Expr)
	}
	if restored.Timezone != original.Timezone {
		t.Fatalf("timezone mismatch: got %q, want %q", restored.Timezone, original.Timezone)
	}
}

// ==========================================================================
// Integration / stress tests
// ==========================================================================

func TestStressManyTasks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 8)

	var completed atomic.Int32
	totalTasks := 500

	gotasks.MustRegister(mgr, "stress.fast", func(ctx context.Context, p EmailPayload) error {
		completed.Add(1)
		return nil
	}, gotasks.HandlerOptions{MaxConcurrent: 8})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	for i := 0; i < totalTasks; i++ {
		_, err := gotasks.EnqueueNow(ctx, mgr, "stress.fast", EmailPayload{
			To: fmt.Sprintf("stress%d@example.com", i),
		})
		if err != nil {
			t.Fatalf("enqueue %d failed: %v", i, err)
		}
	}

	deadline := time.After(30 * time.Second)
	for completed.Load() < int32(totalTasks) {
		select {
		case <-deadline:
			t.Fatalf("stress test timeout: %d/%d completed", completed.Load(), totalTasks)
		case <-time.After(50 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestStressMixedTaskTypes(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 4)

	var emailCompleted, reportCompleted atomic.Int32
	total := 100

	gotasks.MustRegister(mgr, "mix.email", func(ctx context.Context, p EmailPayload) error {
		emailCompleted.Add(1)
		return nil
	}, gotasks.HandlerOptions{MaxConcurrent: 2})

	gotasks.MustRegister(mgr, "mix.report", func(ctx context.Context, p ReportPayload) error {
		reportCompleted.Add(1)
		return nil
	}, gotasks.HandlerOptions{MaxConcurrent: 2})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	for i := 0; i < total; i++ {
		if i%2 == 0 {
			gotasks.EnqueueNow(ctx, mgr, "mix.email", EmailPayload{To: fmt.Sprintf("e%d@example.com", i)})
		} else {
			gotasks.EnqueueNow(ctx, mgr, "mix.report", ReportPayload{ReportID: fmt.Sprintf("r%d", i), Format: "pdf"})
		}
	}

	deadline := time.After(30 * time.Second)
	for emailCompleted.Load()+reportCompleted.Load() < int32(total) {
		select {
		case <-deadline:
			t.Fatalf("mixed stress timeout: emails=%d reports=%d total=%d",
				emailCompleted.Load(), reportCompleted.Load(), total)
		case <-time.After(50 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestStressMixedPriorities(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 4)

	var completed atomic.Int32
	total := 200

	gotasks.MustRegister(mgr, "priority.task", func(ctx context.Context, p EmailPayload) error {
		completed.Add(1)
		return nil
	}, gotasks.HandlerOptions{MaxConcurrent: 4})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	for i := 0; i < total; i++ {
		priority := i % 10
		gotasks.Enqueue(ctx, mgr, "priority.task", EmailPayload{
			To: fmt.Sprintf("p%d@example.com", i),
		}, gotasks.EnqueueOptions{Priority: &priority})
	}

	deadline := time.After(30 * time.Second)
	for completed.Load() < int32(total) {
		select {
		case <-deadline:
			t.Fatalf("priority stress timeout: %d/%d", completed.Load(), total)
		case <-time.After(50 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestStartStopCycles(t *testing.T) {
	for cycle := 0; cycle < 5; cycle++ {
		db := setupTestDB(t)
		store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})
		clock := newTestClock(time.Now())

		mgr, err := gotasks.New(store, gotasks.Options{
			Workers:      2,
			PollInterval: 50 * time.Millisecond,
			Clock:        clock,
		})
		if err != nil {
			t.Fatalf("cycle %d: create failed: %v", cycle, err)
		}

		var completed atomic.Int32
		gotasks.MustRegister(mgr, "cycle.task", func(ctx context.Context, p EmailPayload) error {
			completed.Add(1)
			return nil
		}, gotasks.HandlerOptions{})

		ctx := context.Background()
		if err := mgr.Start(ctx); err != nil {
			t.Fatalf("cycle %d: start failed: %v", cycle, err)
		}

		gotasks.EnqueueNow(ctx, mgr, "cycle.task", EmailPayload{To: "cycle@example.com"})

		deadline := time.After(3 * time.Second)
		for completed.Load() < 1 {
			select {
			case <-deadline:
				t.Fatalf("cycle %d: task not completed", cycle)
			case <-time.After(10 * time.Millisecond):
			}
		}

		shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		mgr.Stop(shutdownCtx)
		cancel()
	}
}

// ==========================================================================
// Manager lifecycle tests
// ==========================================================================

func TestDoubleStartFails(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 1)

	gotasks.MustRegister(mgr, "noop", func(ctx context.Context, p struct{}) error { return nil }, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("first start failed: %v", err)
	}

	err := mgr.Start(ctx)
	if !errors.Is(err, gotasks.ErrAlreadyStarted) {
		t.Fatalf("expected ErrAlreadyStarted, got: %v", err)
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestStopBeforeStartFails(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 1)

	ctx := context.Background()
	err := mgr.Stop(ctx)
	if !errors.Is(err, gotasks.ErrNotStarted) {
		t.Fatalf("expected ErrNotStarted, got: %v", err)
	}
}

func TestEnqueueAfterCloseFails(t *testing.T) {
	clock := newTestClock(time.Now())
	mgr, _ := setupTestManager(t, clock, 1)

	gotasks.MustRegister(mgr, "test.closed", func(ctx context.Context, p EmailPayload) error {
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)

	_, err := gotasks.EnqueueNow(ctx, mgr, "test.closed", EmailPayload{})
	if !errors.Is(err, gotasks.ErrManagerClosed) {
		t.Fatalf("expected ErrManagerClosed, got: %v", err)
	}
}

func TestNewManagerNilStoreFails(t *testing.T) {
	_, err := gotasks.New(nil, gotasks.Options{})
	if err == nil {
		t.Fatal("expected error for nil store")
	}
}

// ==========================================================================
// Recurring task integration test
// ==========================================================================

func TestEnqueueRecurringIntervalTask(t *testing.T) {
	clock := newTestClock(time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC))
	mgr, _ := setupTestManager(t, clock, 2)

	var execCount atomic.Int32
	gotasks.MustRegister(mgr, "test.recurring", func(ctx context.Context, p EmailPayload) error {
		execCount.Add(1)
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	_, err := gotasks.Enqueue(ctx, mgr, "test.recurring", EmailPayload{
		To: "recurring@example.com",
	}, gotasks.EnqueueOptions{
		Recurrence: gotasks.IntervalRecurrence{Every: 1 * time.Hour},
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	// Advance past first occurrence
	clock.Advance(1*time.Hour + 1*time.Minute)
	deadline := time.After(3 * time.Second)
	for execCount.Load() < 1 {
		select {
		case <-deadline:
			t.Fatal("first recurring execution not completed")
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Advance past second occurrence
	clock.Advance(1*time.Hour + 1*time.Minute)
	deadline = time.After(3 * time.Second)
	for execCount.Load() < 2 {
		select {
		case <-deadline:
			t.Fatalf("second recurring execution not completed, count=%d", execCount.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}

func TestEnqueueRecurringCronTask(t *testing.T) {
	clock := newTestClock(time.Date(2025, 6, 1, 11, 58, 0, 0, time.UTC))
	mgr, _ := setupTestManager(t, clock, 2)

	var execCount atomic.Int32
	gotasks.MustRegister(mgr, "test.cron", func(ctx context.Context, p EmailPayload) error {
		execCount.Add(1)
		return nil
	}, gotasks.HandlerOptions{})

	ctx := context.Background()
	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	_, err := gotasks.Enqueue(ctx, mgr, "test.cron", EmailPayload{
		To: "cron@example.com",
	}, gotasks.EnqueueOptions{
		Recurrence: gotasks.CronRecurrence{Expr: "0 * * * *"}, // Every hour on the hour
	})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	// Advance past first occurrence (noon)
	clock.Advance(5 * time.Minute) // 12:03
	deadline := time.After(3 * time.Second)
	for execCount.Load() < 1 {
		select {
		case <-deadline:
			t.Fatal("first cron execution not completed")
		case <-time.After(50 * time.Millisecond):
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	mgr.Stop(shutdownCtx)
}
