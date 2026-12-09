package postgres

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

// App names the behavior tables' migrations in migratekit's ledger.
const App = "crm_behavior"

var chain = func() pgmigrate.Chain {
	dir, err := fs.Sub(migrations, "migrations")
	if err != nil {
		panic(err)
	}
	return pgmigrate.Chain{App: App, FS: dir}
}()

// Migrate applies the behavior migrations to schema, creating it if needed:
// the inbox's schema, such as crm. The pool needs DDL permission.
func Migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	return chain.Migrate(ctx, pool, schema)
}

// MigrateDB is Migrate for a host's database/sql DDL connection.
func MigrateDB(ctx context.Context, db *sql.DB, schema string) error {
	return chain.MigrateDB(ctx, db, schema)
}

// Validate checks with reads only that schema ran every behavior migration
// unchanged. It never creates the schema or applies a migration.
func Validate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	return chain.Validate(ctx, pool, schema)
}
