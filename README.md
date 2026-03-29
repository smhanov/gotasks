# gotasks

[![Go Reference](https://pkg.go.dev/badge/github.com/smhanov/gotasks.svg)](https://pkg.go.dev/github.com/smhanov/gotasks)
[![Go Report Card](https://goreportcard.com/badge/github.com/smhanov/gotasks)](https://goreportcard.com/report/github.com/smhanov/gotasks)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**Persistent background task runner for Go** — typed payloads, retries with backoff, delayed execution, recurring schedules, per-task concurrency limits, and cooperative cancellation. All backed by your existing SQL database.

```
go get github.com/smhanov/gotasks
```

---

## Why gotasks?

Most Go apps need background work: sending emails, generating reports, syncing data. You can use goroutines, but what happens when your process crashes? **gotasks** persists every task in your SQL database so nothing is lost. It's designed for **single-process** apps that want reliability without the complexity of Redis, RabbitMQ, or a separate worker service.

| Feature | gotasks | goroutines | Redis queues |
|---|---|---|---|
| Survives crashes | ✅ | ❌ | ✅ |
| SQL-only (no extra infra) | ✅ | N/A | ❌ |
| Typed payloads (generics) | ✅ | ✅ | ❌ |
| Delayed / scheduled tasks | ✅ | DIY | ✅ |
| Recurring (cron + interval) | ✅ | DIY | Varies |
| Per-type concurrency limits | ✅ | DIY | Varies |
| Cooperative cancellation | ✅ | ✅ | ❌ |
| Terminal task deletion | ✅ | DIY | Varies |
| Zero dependencies beyond DB | ✅ | ✅ | ❌ |

---

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    "github.com/jmoiron/sqlx"
    _ "github.com/mattn/go-sqlite3"

    "github.com/smhanov/gotasks"
    "github.com/smhanov/gotasks/sqlxstore"
)

// 1. Define your payload type
type EmailPayload struct {
    To      string `json:"to"`
    Subject string `json:"subject"`
    Body    string `json:"body"`
}

func main() {
    // 2. Set up your database
    db, _ := sqlx.Open("sqlite3", "tasks.db")
    sqlxstore.Migrate(context.Background(), db, sqlxstore.DialectSQLite, sqlxstore.Options{})
    store, _ := sqlxstore.New(db, sqlxstore.DialectSQLite, sqlxstore.Options{})

    // 3. Create the manager
    mgr, _ := gotasks.New(store, gotasks.Options{
        Workers:      4,
        PollInterval: time.Second,
    })

    // 4. Register a typed handler
    gotasks.MustRegister(mgr, "email.send", func(ctx context.Context, p EmailPayload) error {
        fmt.Printf("Sending email to %s: %s\n", p.To, p.Subject)
        // ... actually send the email ...
        return nil
    }, gotasks.HandlerOptions{
        MaxConcurrent: 2,                                   // max 2 emails at once
        FailurePolicy: gotasks.RetryExponentialBackoff(5, time.Second, time.Minute), // retry up to 5 times
    })

    // 5. Start processing
    ctx := context.Background()
    mgr.Start(ctx)

    // 6. Enqueue a task — it's persisted immediately
    id, _ := gotasks.EnqueueNow(ctx, mgr, "email.send", EmailPayload{
        To:      "user@example.com",
        Subject: "Welcome!",
        Body:    "Thanks for signing up.",
    })
    fmt.Println("Enqueued task:", id)

    // 7. Or schedule for later
    gotasks.EnqueueAfter(ctx, mgr, "email.send", EmailPayload{
        To:      "user@example.com",
        Subject: "How's it going?",
        Body:    "Just checking in.",
    }, 24*time.Hour)

    // Keep running...
    time.Sleep(2 * time.Second)
    mgr.Stop(context.Background())
}
```

---

## Concepts & Lifecycle

### Task Lifecycle

```
            enqueue
               │
               ▼
    ┌──────────────────┐
    │  queued/scheduled │ ◄──── delayed / recurring
    └────────┬─────────┘
             │ claimed by worker
             ▼
    ┌──────────────────┐
    │     running       │
    └──┬─────┬─────┬───┘
       │     │     │
       ▼     ▼     ▼
  completed error cancelled
              │
              ▼
         (retry → scheduled)
```

- **queued** — ready for immediate execution
- **scheduled** — waiting for `run_at` time (delayed or recurring)
- **running** — actively executing in a worker goroutine
- **completed** — handler returned `nil`
- **error** — handler returned an error and the failure policy said to stop
- **cancelled** — cancelled via `gotasks.Cancel()` or by a failure policy

### Task IDs

Every task gets a [ULID](https://github.com/ulid/spec) — lexicographically sortable, unique, and embeddable in URLs.

### At-Least-Once Semantics

Tasks execute **at least once**. If your process crashes mid-execution, the task is reset to `queued` on the next startup via reconciliation. **Make your handlers idempotent** (e.g., check if the email was already sent before sending again).

---

## SQL Store Setup

gotasks ships with `sqlxstore`, a production-ready store backed by [sqlx](https://github.com/jmoiron/sqlx). It supports **SQLite**, **PostgreSQL**, and **MySQL**.

### PostgreSQL

```go
import (
    "github.com/jmoiron/sqlx"
    _ "github.com/lib/pq"
    "github.com/smhanov/gotasks/sqlxstore"
)

db, _ := sqlx.Open("postgres", "postgres://user:pass@localhost/mydb?sslmode=disable")
sqlxstore.Migrate(ctx, db, sqlxstore.DialectPostgres, sqlxstore.Options{})
store, _ := sqlxstore.New(db, sqlxstore.DialectPostgres, sqlxstore.Options{})
```

### MySQL

```go
import (
    "github.com/jmoiron/sqlx"
    _ "github.com/go-sql-driver/mysql"
    "github.com/smhanov/gotasks/sqlxstore"
)

db, _ := sqlx.Open("mysql", "user:pass@tcp(localhost:3306)/mydb?parseTime=true")
sqlxstore.Migrate(ctx, db, sqlxstore.DialectMySQL, sqlxstore.Options{})
store, _ := sqlxstore.New(db, sqlxstore.DialectMySQL, sqlxstore.Options{})
```

### Custom Table Name

```go
store, _ := sqlxstore.New(db, sqlxstore.DialectPostgres, sqlxstore.Options{
    TableName: "background_jobs",
})
```

### Bring Your Own Store

Implement the `gotasks.Store` interface to use any backend (Redis, DynamoDB, etc.):

```go
type Store interface {
    ReconcileStartup(ctx context.Context, now time.Time) error
    Insert(ctx context.Context, rec NewTaskRecord) (Task, error)
    ClaimNextRunnable(ctx context.Context, req ClaimRequest) (*Task, error)
    MarkCompleted(ctx context.Context, id TaskID, version int64, now time.Time) error
    MarkCancelled(ctx context.Context, id TaskID, version int64, now time.Time, reason string) error
    MarkError(ctx context.Context, id TaskID, version int64, now time.Time, taskErr TaskError) error
    Reschedule(ctx context.Context, id TaskID, version int64, nextRunAt time.Time, now time.Time, taskErr *TaskError) error
    RequestCancel(ctx context.Context, id TaskID, now time.Time, reason string) (Task, error)
    DeleteTerminal(ctx context.Context, id TaskID) error
    RescheduleRecurring(ctx context.Context, id TaskID, version int64, nextRunAt time.Time, now time.Time) error
}
```

---

## Scheduling & Retries

### Delayed Execution

```go
// Run 30 minutes from now
gotasks.EnqueueAfter(ctx, mgr, "report.generate", payload, 30*time.Minute)

// Run at a specific time
gotasks.EnqueueAt(ctx, mgr, "report.generate", payload, tomorrow9AM)
```

### Failure Policies

Control what happens when a handler fails:

```go
// Default: mark as error immediately
gotasks.HandlerOptions{
    FailurePolicy: gotasks.StopOnError(),
}

// Retry with fixed delay (up to 3 times, 5s apart)
gotasks.HandlerOptions{
    FailurePolicy: gotasks.RetryFixedDelay(3, 5*time.Second),
}

// Retry with exponential backoff (up to 5 times, 1s → 2s → 4s → 8s → 16s, capped at 1m)
gotasks.HandlerOptions{
    FailurePolicy: gotasks.RetryExponentialBackoff(5, time.Second, time.Minute),
}

// Add jitter to any retry policy to prevent thundering herd
gotasks.HandlerOptions{
    FailurePolicy: gotasks.RetryWithJitter(
        gotasks.RetryExponentialBackoff(5, time.Second, time.Minute),
        0.5, // ±50% jitter
    ),
}
```

### Per-Task Timeouts

```go
gotasks.HandlerOptions{
    Timeout: 30 * time.Second, // context cancelled after 30s
}
```

---

## Cancellation

Cancel a task by ID. If it's queued or scheduled, it's marked cancelled immediately. If it's running, the handler's context is cancelled — your handler should respect `ctx.Done()`.

## Deletion

Delete a task by ID once it has already reached a terminal state (`completed`, `error`, or `cancelled`). This permanently removes the persisted task row.

```go
if err := gotasks.Delete(ctx, mgr, taskID); err != nil {
    if errors.Is(err, gotasks.ErrTaskNotTerminal) {
        // wait until the task finishes or cancel it first
    }
}
```

If you need to combine task deletion with your own application tables in one SQL transaction, `sqlxstore.Store` also provides `DeleteTerminalTx()`.

```go
err := gotasks.Cancel(ctx, mgr, taskID, "user requested cancellation")
```

```go
// In your handler — check for cancellation
gotasks.MustRegister(mgr, "long.task", func(ctx context.Context, p MyPayload) error {
    for _, item := range p.Items {
        select {
        case <-ctx.Done():
            return ctx.Err() // graceful exit
        default:
        }
        processItem(item)
    }
    return nil
}, gotasks.HandlerOptions{})
```

---

## Recurring Tasks

### Fixed Interval

```go
// Run every hour, starting now
id, _ := gotasks.Enqueue(ctx, mgr, "cleanup.old_sessions", payload, gotasks.EnqueueOptions{
    Recurrence: gotasks.IntervalRecurrence{
        Every: time.Hour,
    },
})
```

### Cron Expression

```go
// Run at midnight every day
id, _ := gotasks.Enqueue(ctx, mgr, "report.daily", payload, gotasks.EnqueueOptions{
    Recurrence: gotasks.CronRecurrence{
        Expr: "0 0 * * *",
    },
})
```

### Anchored Interval

```go
// Run every 15 minutes anchored to the top of the hour
id, _ := gotasks.Enqueue(ctx, mgr, "sync.data", payload, gotasks.EnqueueOptions{
    Recurrence: gotasks.IntervalRecurrence{
        Every:  15 * time.Minute,
        Anchor: topOfHour,  // time.Time
    },
})
```

Recurring tasks are automatically rescheduled after each successful execution. The same task record is reused (same ID), so you can cancel a recurring task to stop it permanently.

---

## Priority

Tasks with higher priority are executed first:

```go
gotasks.Enqueue(ctx, mgr, "email.send", payload, gotasks.EnqueueOptions{
    Priority: intPtr(10), // higher = sooner
})
```

Or set a default priority for all tasks of a type:

```go
gotasks.MustRegister(mgr, "critical.alert", handler, gotasks.HandlerOptions{
    DefaultPriority: 100,
})
```

---

## Concurrency Limits

Limit how many tasks of a given type run simultaneously:

```go
gotasks.MustRegister(mgr, "api.call", handler, gotasks.HandlerOptions{
    MaxConcurrent: 3, // at most 3 API calls at once
})
```

This is enforced by a single dispatcher goroutine that serializes task claiming, so the limit is never breached — even under high load.

---

## Panic Recovery

If a handler panics, gotasks recovers the panic, records it as an error on the task, and continues processing other tasks. Your worker pool stays healthy.

---

## Graceful Shutdown

```go
// Signal stop and wait up to 30s for running tasks to finish
shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
mgr.Stop(shutdownCtx)
```

On the next startup, any tasks that were still `running` when the process exited are automatically reset to `queued` via reconciliation.

---

## Idempotency Guidance

Since gotasks provides **at-least-once** semantics, your handlers may execute more than once for the same task (e.g., after a crash). Design handlers to be idempotent:

- **Check before acting**: Query whether the email was already sent, the report already generated, etc.
- **Use database transactions**: Wrap your handler's side effects in a transaction with the task completion.
- **Use unique keys**: If inserting rows, use `ON CONFLICT DO NOTHING` or equivalent.
- **Use the task ID**: `task.ID` is stable across retries — use it as an idempotency key.

---

## Metadata

Attach arbitrary key-value metadata to tasks for filtering, debugging, or auditing:

```go
gotasks.Enqueue(ctx, mgr, "email.send", payload, gotasks.EnqueueOptions{
    Metadata: map[string]string{
        "user_id":    "usr_123",
        "request_id": "req_abc",
    },
})
```

---

## Architecture

```
┌───────────────┐
│   Your App    │
│               │
│  Enqueue() ───┼──► SQL Database (gotasks table)
│               │         │
│  Manager ─────┼─────────┘
│   │           │
│   ├─ Dispatcher (1 goroutine: claims tasks)
│   │     │
│   ├─ Worker 1 ◄─┤
│   ├─ Worker 2 ◄─┤  (execute tasks from channel)
│   ├─ Worker 3 ◄─┤
│   └─ Worker N ◄─┘
│               │
└───────────────┘
```

- **Single dispatcher** serializes task claiming — no race conditions on concurrency limits
- **N worker goroutines** execute tasks in parallel from a shared channel
- **Optimistic concurrency** (version column) prevents double-execution across process restarts
- **Poll + wake** — workers are signaled immediately on enqueue, with fallback polling

---

## Limitations & Non-Goals

- **Single-process only**: gotasks does not coordinate across multiple processes. If you need distributed task processing, use a dedicated queue system.
- **SQL-backed**: Throughput is bounded by your database. For thousands of tasks/second, consider dedicated message queues.
- **At-least-once**: Not exactly-once. Handlers must be idempotent.
- **No task dependencies**: Tasks are independent. There's no built-in support for DAGs or workflows.
- **No web UI**: There's no built-in dashboard. Query the `gotasks` table directly.

---

## API Reference

See the full [Go documentation](https://pkg.go.dev/github.com/smhanov/gotasks).

### Core Functions

| Function | Description |
|---|---|
| `New(store, opts)` | Create a new Manager |
| `Register[T](mgr, type, handler, opts)` | Register a typed handler |
| `MustRegister[T](mgr, type, handler, opts)` | Register or panic |
| `Enqueue[T](ctx, mgr, type, payload, opts)` | Enqueue with options |
| `EnqueueNow[T](ctx, mgr, type, payload)` | Enqueue for immediate execution |
| `EnqueueAt[T](ctx, mgr, type, payload, time)` | Enqueue for a specific time |
| `EnqueueAfter[T](ctx, mgr, type, payload, dur)` | Enqueue after a delay |
| `Cancel(ctx, mgr, id, reason)` | Cancel a task |
| `mgr.Start(ctx)` | Start workers |
| `mgr.Stop(ctx)` | Graceful shutdown |

### Failure Policies

| Policy | Description |
|---|---|
| `StopOnError()` | Mark failed immediately (default) |
| `RetryFixedDelay(max, delay)` | Retry with constant delay |
| `RetryExponentialBackoff(max, base, cap)` | Retry with exponential backoff |
| `RetryWithJitter(policy, factor)` | Add randomized jitter to any policy |

### Recurrence

| Type | Description |
|---|---|
| `IntervalRecurrence{Every, Anchor, CatchUp}` | Fixed interval scheduling |
| `CronRecurrence{Expr}` | Cron expression scheduling |

---

## License

MIT
