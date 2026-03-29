// Package sqlxstore provides a sqlx-based Store implementation for gotasks.
//
// It supports PostgreSQL, MySQL, and SQLite dialects with portable TEXT-based
// JSON columns for maximum cross-database compatibility.
package sqlxstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/smhanov/gotasks"
)

// Dialect identifies the SQL database dialect.
type Dialect string

const (
	DialectPostgres Dialect = "postgres"
	DialectMySQL    Dialect = "mysql"
	DialectSQLite   Dialect = "sqlite"
)

// Options configures the SQL store.
type Options struct {
	// TableName overrides the default table name. Defaults to "gotasks".
	TableName string
}

func (o Options) tableName() string {
	if o.TableName != "" {
		return o.TableName
	}
	return "gotasks"
}

// Store is the sqlx-based persistence backend for gotasks.
type Store struct {
	db      *sqlx.DB
	dialect Dialect
	table   string
}

// New creates a new sqlx-based Store.
func New(db *sqlx.DB, dialect Dialect, opts Options) (*Store, error) {
	if db == nil {
		return nil, fmt.Errorf("sqlxstore: db must not be nil")
	}
	switch dialect {
	case DialectPostgres, DialectMySQL, DialectSQLite:
	default:
		return nil, fmt.Errorf("sqlxstore: unsupported dialect %q", dialect)
	}
	return &Store{
		db:      db,
		dialect: dialect,
		table:   opts.tableName(),
	}, nil
}

// taskRow is the internal database row representation.
type taskRow struct {
	ID       string `db:"id"`
	Type     string `db:"type"`
	Status   string `db:"status"`
	Priority int    `db:"priority"`

	PayloadJSON    string         `db:"payload_json"`
	MetadataJSON   sql.NullString `db:"metadata_json"`
	RecurrenceJSON sql.NullString `db:"recurrence_json"`

	Attempts    int           `db:"attempts"`
	MaxAttempts sql.NullInt64 `db:"max_attempts"`

	RunAt      sql.NullTime `db:"run_at"`
	StartedAt  sql.NullTime `db:"started_at"`
	FinishedAt sql.NullTime `db:"finished_at"`

	CancelRequested   bool           `db:"cancel_requested"`
	CancelReason      sql.NullString `db:"cancel_reason"`
	CancelRequestedAt sql.NullTime   `db:"cancel_requested_at"`

	LastErrorMessage sql.NullString `db:"last_error_message"`
	LastErrorType    sql.NullString `db:"last_error_type"`
	LastErrorDetails sql.NullString `db:"last_error_details"`
	LastErrorAt      sql.NullTime   `db:"last_error_at"`

	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`

	Version int64 `db:"version"`
}

func (r *taskRow) toTask() gotasks.Task {
	t := gotasks.Task{
		ID:              gotasks.TaskID(r.ID),
		Type:            r.Type,
		Status:          gotasks.Status(r.Status),
		Priority:        r.Priority,
		Payload:         json.RawMessage(r.PayloadJSON),
		Attempts:        r.Attempts,
		CancelRequested: r.CancelRequested,
		CreatedAt:       r.CreatedAt.UTC(),
		UpdatedAt:       r.UpdatedAt.UTC(),
		Version:         r.Version,
	}

	if r.MaxAttempts.Valid {
		v := int(r.MaxAttempts.Int64)
		t.MaxAttempts = &v
	}
	if r.RunAt.Valid {
		v := r.RunAt.Time.UTC()
		t.RunAt = &v
	}
	if r.StartedAt.Valid {
		v := r.StartedAt.Time.UTC()
		t.StartedAt = &v
	}
	if r.FinishedAt.Valid {
		v := r.FinishedAt.Time.UTC()
		t.FinishedAt = &v
	}
	if r.CancelReason.Valid {
		t.CancelReason = r.CancelReason.String
	}
	if r.CancelRequestedAt.Valid {
		v := r.CancelRequestedAt.Time.UTC()
		t.CancelRequestedAt = &v
	}
	if r.MetadataJSON.Valid && r.MetadataJSON.String != "" {
		_ = json.Unmarshal([]byte(r.MetadataJSON.String), &t.Metadata)
	}
	if r.RecurrenceJSON.Valid && r.RecurrenceJSON.String != "" {
		var rec gotasks.StoredRecurrence
		if err := json.Unmarshal([]byte(r.RecurrenceJSON.String), &rec); err == nil {
			t.Recurrence = &rec
		}
	}
	if r.LastErrorMessage.Valid {
		te := &gotasks.TaskError{
			Message: r.LastErrorMessage.String,
		}
		if r.LastErrorType.Valid {
			te.Type = r.LastErrorType.String
		}
		if r.LastErrorDetails.Valid {
			te.Details = r.LastErrorDetails.String
		}
		if r.LastErrorAt.Valid {
			te.At = r.LastErrorAt.Time.UTC()
		}
		t.LastError = te
	}

	return t
}

func (s *Store) rebind(query string) string {
	return s.db.Rebind(query)
}

// ReconcileStartup resets interrupted tasks on process startup.
func (s *Store) ReconcileStartup(ctx context.Context, now time.Time) error {
	now = now.UTC()
	query := fmt.Sprintf(
		"UPDATE %s SET status = ?, updated_at = ? WHERE status = ?",
		s.table,
	)
	_, err := s.db.ExecContext(ctx, s.rebind(query),
		string(gotasks.StatusQueued), now, string(gotasks.StatusRunning),
	)
	return err
}

// Insert persists a new task record.
func (s *Store) Insert(ctx context.Context, t gotasks.NewTaskRecord) (gotasks.Task, error) {
	now := t.CreatedAt.UTC()

	var metadataJSON *string
	if t.Metadata != nil {
		b, err := json.Marshal(t.Metadata)
		if err != nil {
			return gotasks.Task{}, fmt.Errorf("failed to marshal metadata: %w", err)
		}
		ms := string(b)
		metadataJSON = &ms
	}

	var recurrenceJSON *string
	if t.Recurrence != nil {
		b, err := json.Marshal(t.Recurrence)
		if err != nil {
			return gotasks.Task{}, fmt.Errorf("failed to marshal recurrence: %w", err)
		}
		rs := string(b)
		recurrenceJSON = &rs
	}

	var runAt *time.Time
	if t.RunAt != nil {
		v := t.RunAt.UTC()
		runAt = &v
	}

	query := fmt.Sprintf(
		"INSERT INTO %s (id, type, status, priority, payload_json, metadata_json, recurrence_json, attempts, run_at, created_at, updated_at, version, cancel_requested) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, 1, ?)",
		s.table,
	)

	_, err := s.db.ExecContext(ctx, s.rebind(query),
		string(t.ID),
		t.Type,
		string(t.Status),
		t.Priority,
		string(t.Payload),
		metadataJSON,
		recurrenceJSON,
		runAt,
		now,
		now,
		false,
	)
	if err != nil {
		return gotasks.Task{}, fmt.Errorf("failed to insert task: %w", err)
	}

	task := gotasks.Task{
		ID:         t.ID,
		Type:       t.Type,
		Status:     t.Status,
		Priority:   t.Priority,
		Payload:    t.Payload,
		Metadata:   t.Metadata,
		RunAt:      runAt,
		Recurrence: t.Recurrence,
		CreatedAt:  now,
		UpdatedAt:  now,
		Version:    1,
	}
	return task, nil
}

// ClaimNextRunnable atomically claims the next runnable task.
func (s *Store) ClaimNextRunnable(ctx context.Context, req gotasks.ClaimRequest) (*gotasks.Task, error) {
	now := req.Now.UTC()

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	// Build WHERE clause
	args := []interface{}{}
	conditions := []string{}

	// Runnable: queued OR (scheduled AND run_at <= now)
	conditions = append(conditions,
		"((status = ? AND (run_at IS NULL OR run_at <= ?)) OR (status = ? AND run_at <= ?))",
	)
	args = append(args,
		string(gotasks.StatusQueued), now,
		string(gotasks.StatusScheduled), now,
	)

	// Exclude saturated types
	if len(req.ExcludeTypes) > 0 {
		placeholders := make([]string, len(req.ExcludeTypes))
		for i, t := range req.ExcludeTypes {
			placeholders[i] = "?"
			args = append(args, t)
		}
		conditions = append(conditions,
			fmt.Sprintf("type NOT IN (%s)", strings.Join(placeholders, ",")),
		)
	}

	where := strings.Join(conditions, " AND ")

	selectQuery := fmt.Sprintf(
		"SELECT id, type, status, priority, payload_json, metadata_json, recurrence_json, attempts, max_attempts, run_at, started_at, finished_at, cancel_requested, cancel_reason, cancel_requested_at, last_error_message, last_error_type, last_error_details, last_error_at, created_at, updated_at, version FROM %s WHERE %s ORDER BY priority DESC, COALESCE(run_at, created_at) ASC, created_at ASC, id ASC LIMIT 1",
		s.table, where,
	)

	if s.dialect == DialectPostgres {
		selectQuery += " FOR UPDATE SKIP LOCKED"
	} else if s.dialect == DialectMySQL {
		selectQuery += " FOR UPDATE"
	}

	var row taskRow
	err = tx.GetContext(ctx, &row, s.db.Rebind(selectQuery), args...)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to select runnable task: %w", err)
	}

	// Update the claimed task
	updateQuery := fmt.Sprintf(
		"UPDATE %s SET status = ?, started_at = ?, attempts = attempts + 1, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
		s.table,
	)
	result, err := tx.ExecContext(ctx, s.db.Rebind(updateQuery),
		string(gotasks.StatusRunning), now, now, row.ID, row.Version,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to claim task: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("failed to check rows affected: %w", err)
	}
	if affected == 0 {
		return nil, gotasks.ErrStoreConflict
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit claim: %w", err)
	}

	row.Status = string(gotasks.StatusRunning)
	row.StartedAt = sql.NullTime{Time: now, Valid: true}
	row.Attempts++
	row.Version++
	row.UpdatedAt = now

	task := row.toTask()
	return &task, nil
}

// MarkCompleted transitions a task to completed.
func (s *Store) MarkCompleted(ctx context.Context, id gotasks.TaskID, version int64, now time.Time) error {
	now = now.UTC()
	query := fmt.Sprintf(
		"UPDATE %s SET status = ?, finished_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
		s.table,
	)
	return s.execWithConflictCheck(ctx, query,
		string(gotasks.StatusCompleted), now, now, string(id), version,
	)
}

// MarkCancelled transitions a task to cancelled.
func (s *Store) MarkCancelled(ctx context.Context, id gotasks.TaskID, version int64, now time.Time, reason string) error {
	now = now.UTC()
	query := fmt.Sprintf(
		"UPDATE %s SET status = ?, finished_at = ?, cancel_reason = ?, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
		s.table,
	)
	return s.execWithConflictCheck(ctx, query,
		string(gotasks.StatusCancelled), now, reason, now, string(id), version,
	)
}

// MarkError transitions a task to error.
func (s *Store) MarkError(ctx context.Context, id gotasks.TaskID, version int64, now time.Time, taskErr gotasks.TaskError) error {
	now = now.UTC()
	query := fmt.Sprintf(
		"UPDATE %s SET status = ?, finished_at = ?, last_error_message = ?, last_error_type = ?, last_error_details = ?, last_error_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
		s.table,
	)
	return s.execWithConflictCheck(ctx, query,
		string(gotasks.StatusError), now,
		taskErr.Message, taskErr.Type, taskErr.Details, taskErr.At.UTC(),
		now, string(id), version,
	)
}

// Reschedule transitions a task to scheduled with a new run_at.
func (s *Store) Reschedule(ctx context.Context, id gotasks.TaskID, version int64, nextRunAt time.Time, now time.Time, taskErr *gotasks.TaskError) error {
	now = now.UTC()
	nextRunAt = nextRunAt.UTC()

	var errMsg, errType, errDetails *string
	var errAt *time.Time
	if taskErr != nil {
		errMsg = &taskErr.Message
		errType = &taskErr.Type
		errDetails = &taskErr.Details
		at := taskErr.At.UTC()
		errAt = &at
	}

	query := fmt.Sprintf(
		"UPDATE %s SET status = ?, run_at = ?, finished_at = NULL, last_error_message = ?, last_error_type = ?, last_error_details = ?, last_error_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
		s.table,
	)
	return s.execWithConflictCheck(ctx, query,
		string(gotasks.StatusScheduled), nextRunAt,
		errMsg, errType, errDetails, errAt,
		now, string(id), version,
	)
}

// RequestCancel sets the cancel flag or transitions to cancelled.
func (s *Store) RequestCancel(ctx context.Context, id gotasks.TaskID, now time.Time, reason string) (gotasks.Task, error) {
	now = now.UTC()

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return gotasks.Task{}, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	selectQuery := fmt.Sprintf(
		"SELECT id, type, status, priority, payload_json, metadata_json, recurrence_json, attempts, max_attempts, run_at, started_at, finished_at, cancel_requested, cancel_reason, cancel_requested_at, last_error_message, last_error_type, last_error_details, last_error_at, created_at, updated_at, version FROM %s WHERE id = ?",
		s.table,
	)

	var row taskRow
	err = tx.GetContext(ctx, &row, s.db.Rebind(selectQuery), string(id))
	if err == sql.ErrNoRows {
		return gotasks.Task{}, gotasks.ErrTaskNotFound
	}
	if err != nil {
		return gotasks.Task{}, fmt.Errorf("failed to fetch task: %w", err)
	}

	status := gotasks.Status(row.Status)
	if status.IsTerminal() {
		return gotasks.Task{}, gotasks.ErrTaskAlreadyTerminal
	}

	var updateQuery string
	var updateArgs []interface{}

	if status == gotasks.StatusRunning {
		updateQuery = fmt.Sprintf(
			"UPDATE %s SET cancel_requested = ?, cancel_reason = ?, cancel_requested_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
			s.table,
		)
		updateArgs = []interface{}{true, reason, now, now, string(id), row.Version}
	} else {
		updateQuery = fmt.Sprintf(
			"UPDATE %s SET status = ?, cancel_requested = ?, cancel_reason = ?, cancel_requested_at = ?, finished_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
			s.table,
		)
		updateArgs = []interface{}{string(gotasks.StatusCancelled), true, reason, now, now, now, string(id), row.Version}
	}

	result, err := tx.ExecContext(ctx, s.db.Rebind(updateQuery), updateArgs...)
	if err != nil {
		return gotasks.Task{}, fmt.Errorf("failed to update cancel: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return gotasks.Task{}, fmt.Errorf("failed to check rows affected: %w", err)
	}
	if affected == 0 {
		return gotasks.Task{}, gotasks.ErrStoreConflict
	}

	if err := tx.Commit(); err != nil {
		return gotasks.Task{}, fmt.Errorf("failed to commit cancel: %w", err)
	}

	row.CancelRequested = true
	row.CancelReason = sql.NullString{String: reason, Valid: true}
	row.CancelRequestedAt = sql.NullTime{Time: now, Valid: true}
	row.Version++
	row.UpdatedAt = now
	if status != gotasks.StatusRunning {
		row.Status = string(gotasks.StatusCancelled)
		row.FinishedAt = sql.NullTime{Time: now, Valid: true}
	}

	task := row.toTask()
	return task, nil
}

// DeleteTerminal permanently removes a terminal task row.
func (s *Store) DeleteTerminal(ctx context.Context, id gotasks.TaskID) error {
	return s.deleteTerminal(ctx, s.db, id)
}

// DeleteTerminalTx permanently removes a terminal task row using an existing transaction.
func (s *Store) DeleteTerminalTx(ctx context.Context, tx *sqlx.Tx, id gotasks.TaskID) error {
	if tx == nil {
		return fmt.Errorf("nil transaction")
	}
	return s.deleteTerminal(ctx, tx, id)
}

func (s *Store) deleteTerminal(ctx context.Context, exec sqlx.ExtContext, id gotasks.TaskID) error {
	tx, ok := exec.(*sqlx.Tx)
	if !ok {
		var err error
		tx, err = s.db.BeginTxx(ctx, nil)
		if err != nil {
			return fmt.Errorf("failed to begin transaction: %w", err)
		}
		defer tx.Rollback()
	}

	selectQuery := fmt.Sprintf(
		"SELECT id, status, version FROM %s WHERE id = ?",
		s.table,
	)

	var row struct {
		ID      string `db:"id"`
		Status  string `db:"status"`
		Version int64  `db:"version"`
	}
	if err := tx.GetContext(ctx, &row, s.rebind(selectQuery), string(id)); err != nil {
		if err == sql.ErrNoRows {
			return gotasks.ErrTaskNotFound
		}
		return fmt.Errorf("failed to fetch task: %w", err)
	}

	if !gotasks.Status(row.Status).IsTerminal() {
		return gotasks.ErrTaskNotTerminal
	}

	deleteQuery := fmt.Sprintf(
		"DELETE FROM %s WHERE id = ? AND version = ?",
		s.table,
	)
	result, err := tx.ExecContext(ctx, s.rebind(deleteQuery), string(id), row.Version)
	if err != nil {
		return fmt.Errorf("failed to delete task: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to check rows affected: %w", err)
	}
	if affected == 0 {
		return gotasks.ErrStoreConflict
	}

	if ok {
		return nil
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit delete: %w", err)
	}
	return nil
}

// RescheduleRecurring resets a completed recurring task for its next run.
func (s *Store) RescheduleRecurring(ctx context.Context, id gotasks.TaskID, version int64, nextRunAt time.Time, now time.Time) error {
	now = now.UTC()
	nextRunAt = nextRunAt.UTC()
	query := fmt.Sprintf(
		"UPDATE %s SET status = ?, run_at = ?, attempts = 0, started_at = NULL, finished_at = NULL, last_error_message = NULL, last_error_type = NULL, last_error_details = NULL, last_error_at = NULL, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
		s.table,
	)
	return s.execWithConflictCheck(ctx, query,
		string(gotasks.StatusScheduled), nextRunAt,
		now, string(id), version,
	)
}

// execWithConflictCheck executes a query and returns ErrStoreConflict if no rows were affected.
func (s *Store) execWithConflictCheck(ctx context.Context, query string, args ...interface{}) error {
	result, err := s.db.ExecContext(ctx, s.rebind(query), args...)
	if err != nil {
		return fmt.Errorf("query failed: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to check rows affected: %w", err)
	}
	if affected == 0 {
		return gotasks.ErrStoreConflict
	}
	return nil
}
