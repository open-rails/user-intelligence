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
	foreignRow, err := store.Enqueue(ctx, pool, foreign)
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

	row, err = store.Enqueue(ctx, pool, d)
	check(t, err)
	claim(row, Claimed)
	first, err = store.Get(ctx, pool, row.Key)
	check(t, err)
	updated, err = store.Settle(ctx, pool, Settlement{Receipt: first, Status: "failed", LastErrorCode: &code, Now: now})
	check(t, err)
	if !updated {
		t.Fatal("attempt could not record failure")
	}
	recovery := Requeue{
		ScopeID: d.ScopeID, Statuses: []string{"failed", Sending},
		From: row.CreatedAt, Until: row.CreatedAt.Add(time.Hour),
		IdleBefore: now.Add(-time.Minute), Now: now.Add(time.Minute).Truncate(time.Microsecond),
	}
	var excluded []Receipt
	for _, createdAt := range []time.Time{recovery.From.Add(-time.Microsecond), recovery.Until} {
		next.SourceID = uuid.New()
		r, err := store.Enqueue(ctx, pool, next)
		check(t, err)
		_, err = pool.Exec(ctx, "UPDATE "+store.table+" SET status='failed',created_at=$3 WHERE scope_id=$1 AND id=$2",
			r.ScopeID, r.ID, createdAt)
		check(t, err)
		r, err = store.Get(ctx, pool, r.Key)
		check(t, err)
		excluded = append(excluded, r)
	}
	_, err = pool.Exec(ctx, "UPDATE "+store.table+" SET status='failed',created_at=$3 WHERE scope_id=$1 AND id=$2",
		foreignRow.ScopeID, foreignRow.ID, recovery.From)
	check(t, err)
	foreignRow, err = store.Get(ctx, pool, foreignRow.Key)
	check(t, err)
	excluded = append(excluded, foreignRow)

	requeued, err := store.Requeue(ctx, pool, recovery)
	check(t, err)
	if len(requeued) != 1 || requeued[0].ID != first.ID || requeued[0].Status != Queued ||
		requeued[0].Attempts != first.Attempts || !requeued[0].UpdatedAt.Equal(recovery.Now) ||
		requeued[0].Address == nil || *requeued[0].Address != address ||
		requeued[0].LastErrorCode == nil || *requeued[0].LastErrorCode != code {
		t.Fatalf("requeued failure: %+v", requeued)
	}
	claim(requeued[0], Claimed)
	for _, r := range excluded {
		got, err := store.Get(ctx, pool, r.Key)
		check(t, err)
		if got.Status != r.Status || !got.UpdatedAt.Equal(r.UpdatedAt) {
			t.Fatalf("requeue touched excluded receipt: %+v", got)
		}
	}
	requeued, err = store.Requeue(ctx, pool, recovery)
	check(t, err)
	if len(requeued) != 0 {
		t.Fatalf("requeued active sender: %+v", requeued)
	}
	recovery.IdleBefore = now.Truncate(time.Microsecond)
	requeued, err = store.Requeue(ctx, pool, recovery)
	check(t, err)
	if len(requeued) != 0 {
		t.Fatalf("requeued sender at idle cutoff: %+v", requeued)
	}
	recovery.IdleBefore = now.Add(time.Microsecond)
	requeued, err = store.Requeue(ctx, pool, recovery)
	check(t, err)
	if len(requeued) != 1 || requeued[0].ID != first.ID || requeued[0].Status != Queued || requeued[0].Attempts != 2 {
		t.Fatalf("requeued idle sender: %+v", requeued)
	}
	deleted, err := store.Delete(ctx, pool, first)
	check(t, err)
	if deleted {
		t.Fatal("stale attempt deleted receipt")
	}
	deleted, err = store.Delete(ctx, pool, requeued[0])
	check(t, err)
	if !deleted {
		t.Fatal("current attempt could not delete receipt")
	}
	_, err = store.Get(ctx, pool, row.Key)
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("deleted receipt: %v", err)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
