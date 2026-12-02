package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/migratekit"
)

// schemaV1SHA256 pins migration 0001. Hosts copy SchemaV1 into their own
// baselines, so its bytes never change: add a migration instead.
const schemaV1SHA256 = "3f96aa8d61a851142ef6bf0311ad418c3a1219d8a79dcf95b413f356ebbd666d"

func TestSchemaV1IsFrozen(t *testing.T) {
	sum := sha256.Sum256([]byte(schemaV1))
	if got := hex.EncodeToString(sum[:]); got != schemaV1SHA256 {
		t.Fatalf("migration 0001 changed (sha256 %s); hosts copied these bytes into their baselines, so add a new migration instead", got)
	}
	list, err := chain.Load("crm")
	check(t, err)
	v1, err := SchemaV1("crm")
	if err != nil || len(list) == 0 || list[0].Content != v1 {
		t.Fatalf("SchemaV1 differs from the migration Migrate runs: %v", err)
	}
	if odd, err := SchemaV1(`odd"name`); err != nil || !strings.Contains(odd, `"odd""name".delivery_receipts`) {
		t.Fatalf("SchemaV1 did not quote the schema: %v", err)
	}
	for _, bad := range []string{"", " crm", "a\x00b", strings.Repeat("s", 64)} {
		if _, err := SchemaV1(bad); err == nil {
			t.Errorf("SchemaV1 accepted schema %q", bad)
		}
	}
}

func database(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL delivery tests")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	check(t, err)
	schema := "crm_receipts_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		gc, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(gc, "DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		pool.Close()
		check(t, err)
	})
	check(t, Migrate(t.Context(), pool, schema))
	check(t, Validate(t.Context(), pool, schema))
	return pool, schema
}

func TestDeliveryAttemptLifecycle(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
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
			got, err := store.Claim(ctx, tx, r, Attempt{Address: address, Now: now, Since: now.Add(-time.Hour), Limit: 1})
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
	updated, err := store.Settle(ctx, pool, first, Settlement{Status: Queued, ErrorCode: "transient_failure", Now: now})
	check(t, err)
	if !updated {
		t.Fatal("first attempt could not schedule its retry")
	}
	retrying, err := store.Get(ctx, pool, row.Key)
	check(t, err)
	if retrying.LastErrorCode == nil || *retrying.LastErrorCode != "transient_failure" {
		t.Fatalf("retry lost its error code: %+v", retrying)
	}
	claim(first, Claimed)
	second, err := store.Get(ctx, pool, row.Key)
	check(t, err)
	updated, err = store.Settle(ctx, pool, first, Settlement{Status: Failed, Now: now})
	check(t, err)
	if updated || second.Attempts != 2 {
		t.Fatalf("stale attempt changed retry: %+v", second)
	}
	updated, err = store.Settle(ctx, pool, second, Settlement{Status: Sent, SentAt: &now, Now: now})
	check(t, err)
	if !updated {
		t.Fatal("second attempt could not record acceptance")
	}
	next := d
	next.SourceID = uuid.New()
	r, err := store.Enqueue(ctx, pool, next)
	check(t, err)
	claim(r, Capped)
	updated, err = store.Settle(ctx, pool, r, Settlement{Status: RateLimited, Now: now})
	check(t, err)
	if !updated {
		t.Fatal("capped receipt could not settle as rate limited")
	}
	foreign := d
	foreign.ScopeID = uuid.New()
	_, err = store.Enqueue(ctx, pool, foreign)
	check(t, err)
	page, err := store.List(ctx, pool, Page{ScopeID: d.ScopeID, SubjectID: d.SubjectID, Limit: 1})
	check(t, err)
	if len(page) != 1 || page[0].ID != r.ID || page[0].Status != RateLimited {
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

func TestStatusIsAClosedSet(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	store := New(schema)
	r, err := store.Enqueue(ctx, pool, Delivery{ScopeID: uuid.New(), SubjectID: uuid.New(), SourceID: uuid.New(), Category: "purchase", Channel: "email"})
	check(t, err)
	now := time.Now().UTC()
	claimed := r
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		for _, address := range []string{"", strings.Repeat("a", 321)} {
			if _, err := store.Claim(ctx, tx, r, Attempt{Address: address, Now: now, Since: now.Add(-time.Hour), Limit: 1}); err == nil {
				t.Errorf("claimed with a %d-byte address", len(address))
			}
		}
		got, err := store.Claim(ctx, tx, r, Attempt{Address: "receipt@example.invalid", Now: now, Since: now.Add(-time.Hour), Limit: 1})
		if err == nil && got != Claimed {
			t.Fatalf("claim = %v", got)
		}
		return err
	}))
	claimed.Attempts++
	for name, v := range map[string]Settlement{
		"typo":            {Status: "rate-limited", Now: now},
		"sending":         {Status: Sending, Now: now},
		"sent without at": {Status: Sent, Now: now},
		"at without sent": {Status: Failed, SentAt: &now, Now: now},
		"bad error code":  {Status: Failed, ErrorCode: "SMTP_550", Now: now},
	} {
		if ok, err := store.Settle(ctx, pool, claimed, v); err == nil || ok {
			t.Errorf("%s settled: %v", name, err)
		}
	}
	if got, err := store.Get(ctx, pool, r.Key); err != nil || got.Status != Sending || got.Attempts != 1 {
		t.Fatalf("a refused settlement changed the receipt: %+v %v", got, err)
	}
	if ok, err := store.Settle(ctx, pool, claimed, Settlement{Status: Failed, ErrorCode: "smtp_550", Now: now}); err != nil || !ok {
		t.Fatalf("valid settlement: %v %v", ok, err)
	}
	for _, status := range Statuses() {
		_, err := pool.Exec(ctx, "UPDATE "+store.table+" SET status=$2 WHERE id=$1 AND $2 NOT IN ('sending','sent')", r.ID, status)
		check(t, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE "+store.table+" SET status='rate-limited' WHERE id=$1", r.ID); err == nil {
		t.Fatal("the table accepted a status outside the set")
	}
	if err := Migrate(ctx, pool, schema); err != nil {
		t.Fatalf("migrating again: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE public.migrations SET content_sha256 = md5(content_sha256) WHERE app = $1 AND schema = $2`, App, schema); err != nil {
		t.Fatal(err)
	}
	if err := Validate(ctx, pool, schema); !errors.Is(err, migratekit.ErrMigrationEdited) {
		t.Fatalf("edited migration accepted: %v", err)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
