// Package pgmigrate applies a package's embedded migratekit chain to a
// host-named schema. Applied migrations are immutable.
package pgmigrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/migratekit"
)

// Placeholder stands for the quoted schema name in migration files.
const Placeholder = "{{schema}}"

// Chain is one package's migrations, recorded in migratekit's ledger under App.
type Chain struct {
	App string
	FS  fs.FS // *.up.sql files at its root
}

// Identifier validates schema and returns it quoted.
func Identifier(schema string) (string, error) {
	if schema == "" || len(schema) > 63 || strings.TrimSpace(schema) != schema || strings.ContainsRune(schema, 0) {
		return "", errors.New("user-intelligence: a nonempty PostgreSQL schema name is required")
	}
	return pgx.Identifier{schema}.Sanitize(), nil
}

// Render replaces the placeholder with the quoted schema.
func Render(sql, schema string) (string, error) {
	name, err := Identifier(schema)
	if err != nil {
		return "", err
	}
	return strings.ReplaceAll(sql, Placeholder, name), nil
}

// Load returns the chain rendered for schema.
func (c Chain) Load(schema string) ([]migratekit.Migration, error) {
	list, err := migratekit.LoadFromFS(c.FS)
	if err != nil {
		return nil, err
	}
	for i := range list {
		if list[i].Content, err = Render(list[i].Content, schema); err != nil {
			return nil, err
		}
	}
	return list, nil
}

// Migrate applies the chain to schema, creating it if needed.
func (c Chain) Migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	if pool == nil {
		return fmt.Errorf("%s: migration pool is required", c.App)
	}
	list, err := c.Load(schema)
	if err != nil {
		return err
	}
	m, err := migratekit.NewPostgresFromPGXPool(pool, c.App)
	if err != nil {
		return err
	}
	defer m.Close()
	return c.apply(ctx, m, schema, list)
}

// MigrateDB is Migrate for a database/sql connection.
func (c Chain) MigrateDB(ctx context.Context, db *sql.DB, schema string) error {
	if db == nil {
		return fmt.Errorf("%s: migration database is required", c.App)
	}
	list, err := c.Load(schema)
	if err != nil {
		return err
	}
	return c.apply(ctx, migratekit.NewPostgres(db, c.App), schema, list)
}

func (c Chain) apply(ctx context.Context, m *migratekit.Postgres, schema string, list []migratekit.Migration) error {
	if err := m.WithSchema(schema).WithImmutableMigrations().ApplyMigrations(ctx, list); err != nil {
		return fmt.Errorf("%s: migrate schema %q: %w", c.App, schema, err)
	}
	return nil
}

// Validate checks with reads only that every migration in the chain is applied
// with its exact content. It never creates the schema. Newer migrations are
// accepted.
func (c Chain) Validate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	if ctx == nil || pool == nil {
		return fmt.Errorf("%s: context and pool are required", c.App)
	}
	list, err := c.Load(schema)
	if err != nil {
		return err
	}
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	m := migratekit.NewPostgres(db, c.App).WithSchema(schema)
	if err := m.ValidateAllApplied(ctx, list); err != nil {
		return fmt.Errorf("%s: schema %q requires migration: %w", c.App, schema, err)
	}
	records, err := m.AppliedRecords(ctx)
	if err != nil {
		return fmt.Errorf("%s: read the migrations of schema %q: %w", c.App, schema, err)
	}
	for _, migration := range list {
		record := records[migratekit.Prefix(migration.Name)]
		if record.Filename != migration.Name || record.Digest != migratekit.ContentDigest(migration.Content) {
			return fmt.Errorf("%s: schema %q ran %s with other content: %w", c.App, schema, migration.Name, migratekit.ErrMigrationEdited)
		}
	}
	return nil
}
