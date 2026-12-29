package chat

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
)

//go:embed migrations/0001_room_sequence.sql
var migrationRoomSequence string

//go:embed migrations/0002_message_outbox.sql
var migrationMessageOutbox string

var migrations = []struct {
	version int
	sql     string
}{
	{1, migrationRoomSequence},
	{2, migrationMessageOutbox},
}

// All schema changes, including version markers, commit atomically. The
// transaction-scoped advisory lock serializes initializers of this app.
func initializeSchema(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(731298415001)"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	if err = applyMigrations(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

func applyMigrations(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`)
	if err != nil {
		return err
	}
	for _, migration := range migrations {
		var exists bool
		err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)", migration.version).Scan(&exists)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		if _, err = tx.ExecContext(ctx, migration.sql); err != nil {
			return fmt.Errorf("migration %d: %w", migration.version, err)
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO schema_migrations(version) VALUES($1)", migration.version); err != nil {
			return err
		}
	}
	return nil
}
