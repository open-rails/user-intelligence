package userintelligence

import (
	"context"
	"crypto/rand"
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestMigrateValidation(t *testing.T) {
	if err := Migrate(t.Context(), nil, DefaultSchema); err == nil {
		t.Error("Migrate(nil pool): expected error")
	}
	if err := MigrateDB(t.Context(), nil, DefaultSchema); err == nil {
		t.Error("MigrateDB(nil db): expected error")
	}
	if err := Validate(t.Context(), nil, DefaultSchema); err == nil {
		t.Error("Validate(nil pool): expected error")
	}
	var nilCtx context.Context
	if err := Validate(nilCtx, nil, DefaultSchema); err == nil {
		t.Error("Validate(nil ctx, nil pool): expected error")
	}
}

func TestMigrateAndValidateAllChains(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL root Migrate tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "crm_all_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})

	// Validate fails before migration and must not create the schema.
	if err := Validate(t.Context(), pool, schema); err == nil {
		t.Fatal("Validate on unmigrated schema: expected error")
	}
	var exists bool
	if err := pool.QueryRow(t.Context(),
		`SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)`, schema,
	).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatalf("Validate created schema %q", schema)
	}

	// Empty / invalid schema rejected before touching database.
	if err := Migrate(t.Context(), pool, ""); err == nil {
		t.Fatal("Migrate with empty schema: expected error")
	}

	// Migrate applies all 8 chains cleanly and is idempotent.
	if err := Migrate(t.Context(), pool, schema); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := Migrate(t.Context(), pool, schema); err != nil {
		t.Fatalf("Migrate (idempotent): %v", err)
	}

	// MigrateDB also succeeds idempotently on the migrated schema.
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := MigrateDB(t.Context(), db, schema); err != nil {
		t.Fatalf("MigrateDB: %v", err)
	}

	// Validate passes read-only across all 8 chains.
	if err := Validate(t.Context(), pool, schema); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	// Verify all expected tables exist in the schema.
	expectedTables := []string{
		"notifications",
		"notification_recipients",
		"notification_app_erasures",
		"feedback",
		"outbox",
		"suppressions",
		"outbox_inbound_messages",
		"journey_events",
		"journey_visitor_links",
		"journey_funnels",
		"poll_questions",
		"poll_options",
		"poll_votes",
		"profiles",
		"behavior_events",
		"behavior_visitor_links",
		"behavior_event_schemas",
		"reading_state",
		"catalog_items",
	}
	for _, tbl := range expectedTables {
		var ok bool
		if err := pool.QueryRow(t.Context(),
			`SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_tables WHERE schemaname = $1 AND tablename = $2)`,
			schema, tbl,
		).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Errorf("expected table %s.%s to exist after Migrate", schema, tbl)
		}
	}
}
