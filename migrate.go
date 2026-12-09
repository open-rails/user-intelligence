// Package userintelligence provides the root migration and validation facade
// for all User Intelligence PostgreSQL schema chains (notifications, feedback,
// outbox, journey, polls, profiles, behavior, and catalog) in one call.
//
// This module is completely independent of the host's authentication system.
package userintelligence

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	catalogpg "github.com/open-rails/user-intelligence/catalog/postgres"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	pollspg "github.com/open-rails/user-intelligence/polls/postgres"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
)

// DefaultSchema is the conventional PostgreSQL schema holding User Intelligence
// tables.
const DefaultSchema = "crm"

type migrator struct {
	migrate   func(context.Context, *pgxpool.Pool, string) error
	migrateDB func(context.Context, *sql.DB, string) error
	validate  func(context.Context, *pgxpool.Pool, string) error
}

var chains = []migrator{
	{notifypg.Migrate, notifypg.MigrateDB, notifypg.Validate},
	{feedbackpg.Migrate, feedbackpg.MigrateDB, feedbackpg.Validate},
	{outbox.Migrate, outbox.MigrateDB, outbox.Validate},
	{journeypg.Migrate, journeypg.MigrateDB, journeypg.Validate},
	{pollspg.Migrate, pollspg.MigrateDB, pollspg.Validate},
	{profilespg.Migrate, profilespg.MigrateDB, profilespg.Validate},
	{behaviorpg.Migrate, behaviorpg.MigrateDB, behaviorpg.Validate},
	{catalogpg.Migrate, catalogpg.MigrateDB, catalogpg.Validate},
}

// Migrate applies all eight User Intelligence migration chains (notify,
// feedback, outbox, journey, polls, profiles, behavior, catalog) in order to
// schema, creating the schema if needed. The pool needs DDL permission.
func Migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	if pool == nil {
		return errors.New("user-intelligence: migration pool is required")
	}
	if _, err := pgmigrate.Identifier(schema); err != nil {
		return err
	}
	for _, c := range chains {
		if err := c.migrate(ctx, pool, schema); err != nil {
			return err
		}
	}
	return nil
}

// MigrateDB applies all eight User Intelligence migration chains in order over
// a host's database/sql DDL connection.
func MigrateDB(ctx context.Context, db *sql.DB, schema string) error {
	if db == nil {
		return errors.New("user-intelligence: migration database is required")
	}
	if _, err := pgmigrate.Identifier(schema); err != nil {
		return err
	}
	for _, c := range chains {
		if err := c.migrateDB(ctx, db, schema); err != nil {
			return err
		}
	}
	return nil
}

// Validate checks, with reads only, that every User Intelligence migration
// chain ran unchanged in schema. It never creates the schema or writes DDL.
func Validate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	if ctx == nil || pool == nil {
		return errors.New("user-intelligence: context and pool are required")
	}
	if _, err := pgmigrate.Identifier(schema); err != nil {
		return err
	}
	for _, c := range chains {
		if err := c.validate(ctx, pool, schema); err != nil {
			return err
		}
	}
	return nil
}
