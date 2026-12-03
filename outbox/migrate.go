package outbox

import (
	"context"
	"embed"
	"io/fs"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

//go:embed migrations/*.up.sql
var migrations embed.FS

// App names the outbox's migrations in migratekit's ledger.
const App = "crm_outbox"

var chain = func() pgmigrate.Chain {
	dir, err := fs.Sub(migrations, "migrations")
	if err != nil {
		panic(err)
	}
	return pgmigrate.Chain{App: App, FS: dir}
}()

// Migrate applies the outbox's migrations to schema, creating it if needed.
// The pool needs DDL permission.
func Migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	return chain.Migrate(ctx, pool, schema)
}

// Validate checks with reads only that schema ran every outbox migration
// unchanged.
func Validate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	return chain.Validate(ctx, pool, schema)
}
