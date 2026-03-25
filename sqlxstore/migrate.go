package sqlxstore

import (
	"context"
	"fmt"

	"github.com/jmoiron/sqlx"
)

// Migrate creates or updates the task table schema.
// This operation is idempotent.
func Migrate(ctx context.Context, db *sqlx.DB, dialect Dialect, opts Options) error {
	table := opts.tableName()

	var schema string
	switch dialect {
	case DialectSQLite:
		schema = sqliteSchema(table)
	case DialectPostgres:
		schema = postgresSchema(table)
	case DialectMySQL:
		schema = mysqlSchema(table)
	default:
		return fmt.Errorf("sqlxstore: unsupported dialect %q for migration", dialect)
	}

	_, err := db.ExecContext(ctx, schema)
	if err != nil {
		return fmt.Errorf("sqlxstore: migration failed: %w", err)
	}

	// Create indexes
	indexes := indexStatements(table, dialect)
	for _, idx := range indexes {
		if _, err := db.ExecContext(ctx, idx); err != nil {
			return fmt.Errorf("sqlxstore: index creation failed: %w", err)
		}
	}

	return nil
}

func sqliteSchema(table string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    id               VARCHAR(26) PRIMARY KEY,
    type             VARCHAR(191) NOT NULL,
    status           VARCHAR(32) NOT NULL,
    priority         INTEGER NOT NULL DEFAULT 0,

    payload_json     TEXT NOT NULL,
    metadata_json    TEXT NULL,
    recurrence_json  TEXT NULL,

    attempts         INTEGER NOT NULL DEFAULT 0,
    max_attempts     INTEGER NULL,

    run_at           TIMESTAMP NULL,
    started_at       TIMESTAMP NULL,
    finished_at      TIMESTAMP NULL,

    cancel_requested BOOLEAN NOT NULL DEFAULT 0,
    cancel_reason    TEXT NULL,
    cancel_requested_at TIMESTAMP NULL,

    last_error_message TEXT NULL,
    last_error_type    VARCHAR(191) NULL,
    last_error_details TEXT NULL,
    last_error_at      TIMESTAMP NULL,

    created_at       TIMESTAMP NOT NULL,
    updated_at       TIMESTAMP NOT NULL,

    version          BIGINT NOT NULL DEFAULT 1
)`, table)
}

func postgresSchema(table string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    id               VARCHAR(26) PRIMARY KEY,
    type             VARCHAR(191) NOT NULL,
    status           VARCHAR(32) NOT NULL,
    priority         INTEGER NOT NULL DEFAULT 0,

    payload_json     TEXT NOT NULL,
    metadata_json    TEXT NULL,
    recurrence_json  TEXT NULL,

    attempts         INTEGER NOT NULL DEFAULT 0,
    max_attempts     INTEGER NULL,

    run_at           TIMESTAMP NULL,
    started_at       TIMESTAMP NULL,
    finished_at      TIMESTAMP NULL,

    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    cancel_reason    TEXT NULL,
    cancel_requested_at TIMESTAMP NULL,

    last_error_message TEXT NULL,
    last_error_type    VARCHAR(191) NULL,
    last_error_details TEXT NULL,
    last_error_at      TIMESTAMP NULL,

    created_at       TIMESTAMP NOT NULL,
    updated_at       TIMESTAMP NOT NULL,

    version          BIGINT NOT NULL DEFAULT 1
)`, table)
}

func mysqlSchema(table string) string {
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (\n"+
		"    id               VARCHAR(26) PRIMARY KEY,\n"+
		"    `type`           VARCHAR(191) NOT NULL,\n"+
		"    status           VARCHAR(32) NOT NULL,\n"+
		"    priority         INTEGER NOT NULL DEFAULT 0,\n"+
		"\n"+
		"    payload_json     TEXT NOT NULL,\n"+
		"    metadata_json    TEXT NULL,\n"+
		"    recurrence_json  TEXT NULL,\n"+
		"\n"+
		"    attempts         INTEGER NOT NULL DEFAULT 0,\n"+
		"    max_attempts     INTEGER NULL,\n"+
		"\n"+
		"    run_at           TIMESTAMP NULL,\n"+
		"    started_at       TIMESTAMP NULL,\n"+
		"    finished_at      TIMESTAMP NULL,\n"+
		"\n"+
		"    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,\n"+
		"    cancel_reason    TEXT NULL,\n"+
		"    cancel_requested_at TIMESTAMP NULL,\n"+
		"\n"+
		"    last_error_message TEXT NULL,\n"+
		"    last_error_type    VARCHAR(191) NULL,\n"+
		"    last_error_details TEXT NULL,\n"+
		"    last_error_at      TIMESTAMP NULL,\n"+
		"\n"+
		"    created_at       TIMESTAMP NOT NULL,\n"+
		"    updated_at       TIMESTAMP NOT NULL,\n"+
		"\n"+
		"    version          BIGINT NOT NULL DEFAULT 1\n"+
		")", table)
}

func indexStatements(table string, dialect Dialect) []string {
	return []string{
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_%s_runnable ON %s (status, run_at, priority, created_at)`, table, table),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_%s_type_status ON %s (type, status)`, table, table),
	}
}
