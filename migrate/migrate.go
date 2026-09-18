// Package migrate applies User Intelligence's Postgres lineage. A host calls
// it from its own migrate step, beside (and independently of) ContentKit's.
package migrate

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/migratekit"

	"github.com/open-rails/user-intelligence/migrations"
)

const (
	// App is this lineage's migratekit ledger label.
	App = "user-intelligence"
	// DefaultSchema is where the modules' tables live.
	DefaultSchema = "user_intelligence"
)

// Postgres creates the schema when missing and applies the lineage into it.
// Idempotent. The role needs CREATE on the database for the pgvector
// extension the first time.
func Postgres(ctx context.Context, db *sql.DB, schema string) error {
	if db == nil {
		return fmt.Errorf("migrate: database is required")
	}
	if schema == "" {
		schema = DefaultSchema
	}
	migs, err := migratekit.Load(migrations.Postgres, ".", migratekit.RequireParentLinks())
	if err != nil {
		return fmt.Errorf("migrate: load lineage: %w", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
		return fmt.Errorf("migrate: ensure schema: %w", err)
	}
	if err := migratekit.NewPostgres(db, App).WithSchema(schema).ApplyMigrations(ctx, migs); err != nil {
		return fmt.Errorf("migrate: apply lineage: %w", err)
	}
	return nil
}
