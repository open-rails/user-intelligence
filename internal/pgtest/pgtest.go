// Package pgtest gives every integration test a real Postgres with pgvector.
// USER_INTELLIGENCE_TEST_URL reuses an existing database (CI's service
// container, a local dev instance); otherwise one testcontainer is started for
// the test binary and terminated when it exits.
package pgtest

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/open-rails/user-intelligence/migrate"
)

const defaultImage = "pgvector/pgvector:pg18"

var (
	once      sync.Once
	dsn       string
	startErr  error
	container *postgres.PostgresContainer
)

// Main starts the database once for the calling test package and tears it down
// afterwards. Every package with integration tests calls it from TestMain.
func Main(m *testing.M) int {
	code := m.Run()
	if container != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = testcontainers.TerminateContainer(container, testcontainers.StopTimeout(10*time.Second))
		_ = ctx
	}
	return code
}

func start() {
	if v := os.Getenv("USER_INTELLIGENCE_TEST_URL"); v != "" {
		dsn = v
		return
	}
	if os.Getenv("USER_INTELLIGENCE_TEST_NO_DOCKER") != "" {
		startErr = fmt.Errorf("USER_INTELLIGENCE_TEST_URL is unset and docker is disabled")
		return
	}
	image := os.Getenv("USER_INTELLIGENCE_TEST_IMAGE")
	if image == "" {
		image = defaultImage
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	c, err := postgres.Run(ctx, image,
		postgres.WithDatabase("userintel_test"),
		postgres.WithUsername("userintel"),
		postgres.WithPassword("userintel"),
		postgres.BasicWaitStrategies(),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("5432/tcp").WithStartupTimeout(3*time.Minute)),
	)
	if err != nil {
		startErr = fmt.Errorf("start %s: %w", image, err)
		return
	}
	container = c
	dsn, startErr = c.ConnectionString(ctx, "sslmode=disable")
}

// Pool returns a pool on the shared test database, skipping when neither a DSN
// nor docker is available.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	once.Do(start)
	if startErr != nil {
		t.Skipf("pgtest: %v", startErr)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 6
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// DB opens a database/sql handle on the shared test database, for lineages
// applied through migratekit (this library's and ContentKit's).
func DB(t testing.TB) *sql.DB {
	t.Helper()
	once.Do(start)
	if startErr != nil {
		t.Skipf("pgtest: %v", startErr)
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// Schema creates a disposable schema, applies the lineage into it the way a
// host's migrate step does, and drops it (with its ledger rows) on cleanup.
func Schema(t testing.TB, ctx context.Context) (*pgxpool.Pool, string) {
	t.Helper()
	pool := Pool(t)
	name := fmt.Sprintf("ui_test_%d_%d", os.Getpid(), time.Now().UnixNano())
	quoted := pgx.Identifier{name}.Sanitize()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, _ = pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+quoted+" CASCADE")
		_, _ = pool.Exec(ctx, "DELETE FROM public.migrations WHERE schema = $1", name)
	})
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db := stdlib.OpenDB(*cfg)
	defer db.Close()
	if err := migrate.Postgres(ctx, db, name); err != nil {
		t.Fatalf("migrate into %s: %v", name, err)
	}
	return pool, name
}
