package river

import (
	"context"
	"database/sql"
	"embed"
	"io/fs"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

//go:embed migrations/*.up.sql
var migrations embed.FS

//go:embed migrations/0001_notification_versions.up.sql
var schemaV1 string

// App names the queue's migrations in migratekit's ledger.
const App = "crm_notification_versions"

var chain = func() pgmigrate.Chain {
	dir, err := fs.Sub(migrations, "migrations")
	if err != nil {
		panic(err)
	}
	return pgmigrate.Chain{App: App, FS: dir}
}()

// Migrate applies the queue's migrations to schema in the producer's
// database, creating it if needed. The pool needs DDL permission.
func Migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	return chain.Migrate(ctx, pool, schema)
}

// MigrateDB is Migrate for a host's database/sql DDL connection.
func MigrateDB(ctx context.Context, db *sql.DB, schema string) error {
	return chain.MigrateDB(ctx, db, schema)
}

// Validate checks with reads only that schema ran every queue migration
// unchanged. It never creates the schema or applies a migration.
func Validate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	return chain.Validate(ctx, pool, schema)
}

// SchemaV1 is migration 0001 rendered for schema: the version table for a host
// that keeps its own schema baseline instead of running Migrate. Copy it into
// that baseline verbatim. These bytes never change; a later change is a new
// migration and SchemaV2.
func SchemaV1(schema string) (string, error) {
	return pgmigrate.Render(schemaV1, schema)
}
