package postgres

import (
	"context"
	"database/sql"
	"embed"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

//go:embed migrations/*.up.sql
var migrations embed.FS

//go:embed migrations/0001_delivery_receipts.up.sql
var schemaV1 string

// App names the receipt table's migrations in migratekit's ledger.
const App = "crm_delivery_receipts"

var chain = func() pgmigrate.Chain {
	dir, err := fs.Sub(migrations, "migrations")
	if err != nil {
		panic(err)
	}
	return pgmigrate.Chain{App: App, FS: dir}
}()

// Migrate applies the receipt table's migrations to schema, creating it if
// needed. The pool needs DDL permission.
func Migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	return chain.Migrate(ctx, pool, schema)
}

// MigrateDB is Migrate for a host's database/sql DDL connection.
func MigrateDB(ctx context.Context, db *sql.DB, schema string) error {
	return chain.MigrateDB(ctx, db, schema)
}

// Validate checks with reads only that schema ran every receipt migration
// unchanged. It never creates the schema or applies a migration.
func Validate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	return chain.Validate(ctx, pool, schema)
}

// SchemaV1 is migration 0001 rendered for schema: the receipt table for a host
// that keeps its own schema baseline instead of running Migrate. Copy it into
// that baseline verbatim and add foreign keys to your identities beside it.
// These bytes never change; a later change is a new migration and SchemaV2.
func SchemaV1(schema string) string {
	return strings.ReplaceAll(schemaV1, pgmigrate.Placeholder, pgx.Identifier{schema}.Sanitize())
}
