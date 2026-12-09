package embedded_test

import (
	"context"
	"crypto/rand"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/server"
)

func TestPostgresEmbeddedVsRemoteParity(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL embedded-vs-remote parity tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	fixedNow := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return fixedNow }

	makeSchema := func(prefix string) string {
		schema := prefix + "_" + strings.ToLower(rand.Text())
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
				t.Error(err)
			}
		})
		return schema
	}

	var embeddedSnap, remoteSnap paritySnapshot

	t.Run("embedded-postgres", func(t *testing.T) {
		schema := makeSchema("crm_emb")
		eng, err := embedded.New(t.Context(), embedded.Config{
			Schema:        schema,
			Now:           nowFn,
			PruneInterval: time.Hour,
		}, embedded.Deps{Postgres: pool})
		if err != nil {
			t.Fatalf("embedded.New: %v", err)
		}
		// Verify SkipMigrations validates the already-migrated schema read-only.
		engRO, err := embedded.New(t.Context(), embedded.Config{
			Schema:         schema,
			SkipMigrations: true,
			Now:            nowFn,
		}, embedded.Deps{Postgres: pool})
		if err != nil {
			t.Fatalf("embedded.New (SkipMigrations): %v", err)
		}
		if err := engRO.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() {
			if err := engRO.Close(t.Context()); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		embeddedSnap = runClientParitySuite(t, eng.Scope(parityScope), fixedNow)
	})

	t.Run("remote-postgres", func(t *testing.T) {
		schema := makeSchema("crm_rem")
		// Migrate via embedded.New once, then point server.NewPostgres at the same schema.
		if _, err := embedded.New(t.Context(), embedded.Config{
			Schema: schema,
			Now:    nowFn,
		}, embedded.Deps{Postgres: pool}); err != nil {
			t.Fatalf("migrate schema: %v", err)
		}
		srv, err := server.NewPostgres(server.PostgresConfig{
			Pool:   pool,
			Schema: schema,
			Keys: []server.APIKey{
				{Scope: parityScope, Secret: paritySvcKey, Role: server.RoleService, Name: "parity-pg"},
			},
			Now: nowFn,
		})
		if err != nil {
			t.Fatalf("server.NewPostgres: %v", err)
		}
		ts := httptest.NewServer(srv)
		defer ts.Close()

		c, err := client.New(client.Config{
			BaseURL:       ts.URL,
			APIKey:        paritySvcKey,
			ExpectedScope: parityScope,
		})
		if err != nil {
			t.Fatalf("client.New: %v", err)
		}
		remoteSnap = runClientParitySuite(t, c, fixedNow)
	})

	if !reflect.DeepEqual(embeddedSnap, remoteSnap) {
		t.Fatalf("PostgreSQL embedded vs remote parity divergence:\nembedded: %+v\nremote:   %+v", embeddedSnap, remoteSnap)
	}
}
