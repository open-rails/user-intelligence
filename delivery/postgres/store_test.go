package postgres

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestDeliveryAttemptLifecycle(t *testing.T) {
	ctx := t.Context()
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL delivery tests")
	}
	pool, err := pgxpool.New(ctx, dsn)
	check(t, err)
	t.Cleanup(pool.Close)
	schema := "receipt_" + uuid.New().String()
	name := pgx.Identifier{schema}.Sanitize()
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+name)
	check(t, err)
	t.Cleanup(func() {
		gc, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(gc, "DROP SCHEMA "+name+" CASCADE")
		check(t, err)
	})
	_, err = pool.Exec(ctx, SchemaSQL(schema))
	check(t, err)
	store := New(schema)
	d := Delivery{ScopeID: uuid.New(), SubjectID: uuid.New(), SourceID: uuid.New(), Category: "purchase", Channel: "email"}
	row, err := store.Enqueue(ctx, pool, d)
	check(t, err)
	_, err = store.Enqueue(ctx, pool, d)
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("duplicate enqueue: %v", err)
	}
	now := time.Now().UTC()
	address := "receipt@example.invalid"
	claim := func(r Receipt, want Claim) {
		t.Helper()
		check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			got, err := store.Claim(ctx, tx, Attempt{Receipt: r, Address: address, Now: now, Since: now.Add(-time.Hour), Limit: 1})
			if err == nil && got != want {
				t.Fatalf("claim = %v, want %v", got, want)
			}
			return err
		}))
	}
	claim(row, Claimed)
	claim(row, Stale)
	first, err := store.Get(ctx, pool, row.Key)
	check(t, err)
	if first.Attempts != 1 || first.Status != Sending || first.Address == nil || *first.Address != address {
		t.Fatalf("first attempt: %+v", first)
	}
	code := "transient_failure"
	updated, err := store.Settle(ctx, pool, Settlement{Receipt: first, Status: Queued, LastErrorCode: &code, Now: now})
	check(t, err)
	if !updated {
		t.Fatal("first attempt could not schedule its retry")
	}
	claim(first, Claimed)
	second, err := store.Get(ctx, pool, row.Key)
	check(t, err)
	updated, err = store.Settle(ctx, pool, Settlement{Receipt: first, Status: "failed", Now: now})
	check(t, err)
	if updated || second.Attempts != 2 {
		t.Fatalf("stale attempt changed retry: %+v", second)
	}
	updated, err = store.Settle(ctx, pool, Settlement{Receipt: second, Status: Sent, SentAt: &now, Now: now})
	check(t, err)
	if !updated {
		t.Fatal("second attempt could not record acceptance")
	}
	next := d
	next.SourceID = uuid.New()
	r, err := store.Enqueue(ctx, pool, next)
	check(t, err)
	claim(r, Capped)
	foreign := d
	foreign.ScopeID = uuid.New()
	_, err = store.Enqueue(ctx, pool, foreign)
	check(t, err)
	page, err := store.List(ctx, pool, Page{ScopeID: d.ScopeID, SubjectID: d.SubjectID, Limit: 1})
	check(t, err)
	if len(page) != 1 || page[0].ID != r.ID {
		t.Fatalf("first page: %+v", page)
	}
	page, err = store.List(ctx, pool, Page{ScopeID: d.ScopeID, SubjectID: d.SubjectID, AfterAt: &r.CreatedAt, AfterID: &r.ID, Limit: 1})
	check(t, err)
	if len(page) != 1 || page[0].Status != Sent || page[0].Attempts != 2 || page[0].LastErrorCode != nil {
		t.Fatalf("second page: %+v", page)
	}
	check(t, store.DeleteSubject(ctx, pool, d.ScopeID, d.SubjectID))
	if c, err := store.CountScope(ctx, pool, d.ScopeID); err != nil || c != 0 {
		t.Fatalf("erased scope still has receipts: %d %v", c, err)
	}
	if c, err := store.CountScope(ctx, pool, foreign.ScopeID); err != nil || c != 1 {
		t.Fatalf("erasure crossed scopes: %d %v", c, err)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
