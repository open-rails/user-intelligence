package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/migratekit"
	"github.com/open-rails/user-intelligence/internal/cursor"
	"github.com/open-rails/user-intelligence/notify"
)

const (
	alice    = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob      = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
	carol    = "c3a0d6b1-0f4e-4a7b-8c2d-9e1f0a3b5c7d"
	unlinked = "0b1c2d3e-4f50-4617-8293-a4b5c6d7e8f9"
)

func database(t *testing.T) (*Store, *pgxpool.Pool, string) {
	t.Helper()
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL inbox tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "crm_test_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})
	if err = Migrate(t.Context(), pool, schema); err != nil {
		t.Fatal(err)
	}
	// Hosts using database/sql share the same migration ledger and tables.
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = MigrateDB(t.Context(), db, schema); err != nil {
		t.Fatal(err)
	}
	s, err := New(pool, Config{Schema: schema, Scope: "tenant-a"})
	if err != nil {
		t.Fatal(err)
	}
	return s, pool, schema
}

func input(id string) notify.Input {
	return notify.Input{Recipient: notify.Recipient{Audience: notify.AudienceUser, ID: alice}, Origin: notify.Origin{System: "billing.example", Scope: "merchant-1", ID: id},
		Kind: "payment.failed", Data: []byte(`{"amount":"9007199254740993","future":{"field":true}}`), CreatedAt: time.Date(2026, 10, 11, 0, 0, 0, 0, time.UTC),
		Status: notify.StatusOpen, Visibility: notify.VisibilityTenant}
}

// publish applies in at producer revision 1 and returns the stored item.
func publish(t *testing.T, s *Store, in notify.Input) notify.Item {
	t.Helper()
	if err := s.Apply(t.Context(), []notify.Mutation{{Input: in, Sequence: 1}}); err != nil {
		t.Fatal(err)
	}
	n, err := stored(t.Context(), s, in)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// stored reads an item by producer identity, outside any app view.
func stored(ctx context.Context, s *Store, in notify.Input) (notify.Item, error) {
	r, err := notify.ValidateRecipient(in.Recipient)
	if err != nil {
		return notify.Item{}, err
	}
	return scan(s.pool.QueryRow(ctx, `SELECT `+columns+` FROM `+s.table+` WHERE scope=$1 AND audience=$2 AND recipient=$3 AND source=$4 AND source_scope=$5 AND source_id=$6`,
		s.scope, r.Audience, r.ID, in.Origin.System, in.Origin.Scope, in.Origin.ID))
}

func TestReplayReadAndResolutionAreIndependent(t *testing.T) {
	s, _, _ := database(t)
	ctx := t.Context()
	in := input("event-1")
	n := publish(t, s, in)
	if _, err := s.SetRead(ctx, in.Recipient, n.ID, true); err != nil {
		t.Fatal(err)
	}
	page, err := s.List(ctx, in.Recipient, notify.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	n = page.Items[0]
	if n.ReadAt == nil || n.Status != notify.StatusOpen || n.ResolvedAt != nil {
		t.Fatalf("reading resolved work: %+v", n)
	}
	resolved, err := s.Transition(ctx, in.Recipient, n.ID, n.Revision, notify.StatusResolved)
	if err != nil {
		t.Fatal(err)
	}
	if resolved.ReadAt == nil || resolved.ResolvedAt == nil {
		t.Fatalf("missing separate state: %+v", resolved)
	}
	if _, err = s.Transition(ctx, in.Recipient, n.ID, n.Revision, notify.StatusDismissed); !errors.Is(err, hnotify.ErrConflict) {
		t.Fatalf("stale transition: %v", err)
	}
	replay := publish(t, s, in)
	if replay.ID != n.ID || replay.Status != notify.StatusResolved || replay.Revision != resolved.Revision || !strings.Contains(string(replay.Data), "9007199254740993") {
		t.Fatalf("retry reset state/content: %+v", replay)
	}
	if _, err = s.SetRead(ctx, in.Recipient, n.ID, false); err != nil {
		t.Fatal(err)
	}
	page, _ = s.List(ctx, in.Recipient, notify.ListOptions{UnreadOnly: true})
	if len(page.Items) != 1 || page.Items[0].Status != notify.StatusResolved {
		t.Fatalf("unread changed workflow: %+v", page)
	}
	in = input("notice")
	in.Status = notify.StatusNotice
	in.ActionRequested = true // Historical request, without a tracked workflow.
	n = publish(t, s, in)
	if !n.ActionRequested || n.Status != notify.StatusNotice {
		t.Fatalf("history became open work: %+v", n)
	}
	if _, err = s.Transition(ctx, in.Recipient, n.ID, n.Revision, notify.StatusResolved); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("general notice gained workflow: %v", err)
	}
}

func TestRecipientSpellingsShareOneInbox(t *testing.T) {
	s, pool, _ := database(t)
	ctx := t.Context()
	in := input("spelled")
	in.Recipient.ID = strings.ToUpper(strings.ReplaceAll(alice, "-", ""))
	n := publish(t, s, in)
	if n.Recipient.ID != alice {
		t.Fatalf("stored spelling %q, want %q", n.Recipient.ID, alice)
	}
	for _, spelling := range []string{alice, strings.ToUpper(alice), "{" + alice + "}"} {
		page, err := s.List(ctx, notify.Recipient{Audience: notify.AudienceUser, ID: spelling}, notify.ListOptions{})
		if err != nil || len(page.Items) != 1 || page.Items[0].ID != n.ID {
			t.Fatalf("%s read another inbox: %+v %v", spelling, page, err)
		}
	}
	if _, err := s.List(ctx, notify.Recipient{Audience: notify.AudienceUser, ID: "alice"}, notify.ListOptions{}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("opaque recipient accepted: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO `+s.recipients+`(scope,audience,recipient) VALUES($1,'user',$2)`, s.scope, strings.ToUpper(alice)); err == nil {
		t.Fatal("the database stored a second spelling of one recipient")
	}
}

func TestConcurrentApplyAndTransactionRollback(t *testing.T) {
	s, pool, _ := database(t)
	ctx := t.Context()
	in := input("concurrent")
	var wg sync.WaitGroup
	errs := make(chan error, 12)
	for range 12 {
		wg.Go(func() { errs <- s.Apply(ctx, []notify.Mutation{{Input: in, Sequence: 1}}) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ApplyTx(ctx, tx, []notify.Mutation{{Input: input("rolled-back"), Sequence: 1}}); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	page, err := s.List(ctx, in.Recipient, notify.ListOptions{})
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("duplicate or rolled-back item visible: %+v %v", page, err)
	}
}

func TestScopeAudienceRecipientIsolationAndPagination(t *testing.T) {
	s, pool, schema := database(t)
	ctx := t.Context()
	in := input("a")
	first := publish(t, s, in)
	in.Origin.ID = "b"
	publish(t, s, in)
	other, err := New(pool, Config{Schema: schema, Scope: "tenant-b"})
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []*Store{s, other} {
		x := input("same-source")
		x.Recipient.ID = bob
		publish(t, target, x)
	}
	op := input("operator")
	op.Recipient = notify.Recipient{Audience: notify.AudienceOperator, ID: alice}
	publish(t, s, op)
	page, err := s.List(ctx, in.Recipient, notify.ListOptions{Limit: 1})
	if err != nil || len(page.Items) != 1 || page.NextCursor == "" {
		t.Fatalf("first page: %+v %v", page, err)
	}
	next, err := s.List(ctx, in.Recipient, notify.ListOptions{Limit: 1, Cursor: page.NextCursor})
	if err != nil || len(next.Items) != 1 || next.Items[0].ID == page.Items[0].ID || next.NextCursor != "" {
		t.Fatalf("second page: %+v %v", next, err)
	}
	if _, err = other.List(ctx, in.Recipient, notify.ListOptions{Cursor: page.NextCursor}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("cross scope cursor: %v", err)
	}
	if _, err = s.List(ctx, op.Recipient, notify.ListOptions{Cursor: page.NextCursor}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("cross audience cursor: %v", err)
	}
	if _, err = other.SetRead(ctx, in.Recipient, first.ID, true); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("foreign scope mutation: %v", err)
	}
	if _, err = s.SetRead(ctx, op.Recipient, first.ID, true); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("foreign audience mutation: %v", err)
	}
	if _, err = s.List(ctx, in.Recipient, notify.ListOptions{UnreadOnly: true, Cursor: page.NextCursor}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("changed filter cursor: %v", err)
	}
}

func TestErasureFencesConcurrentAndDelayedPublication(t *testing.T) {
	s, pool, _ := database(t)
	ctx := t.Context()
	in := input("before-erasure")
	publish(t, s, in)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err = s.EraseRecipientTx(ctx, tx, in.Recipient); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- s.Apply(ctx, []notify.Mutation{{Input: input("racing"), Sequence: 1}}) }()
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err = <-result; err != nil {
		t.Fatalf("racing publication to an erased recipient must be dropped, not refused: %v", err)
	}
	if err = s.Apply(ctx, []notify.Mutation{{Input: in, Sequence: 2}}); err != nil {
		t.Fatalf("delayed replay: %v", err)
	}
	var rows int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM `+s.table+` WHERE recipient=$1`, alice).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("erased recipient still has %d items: %v", rows, err)
	}
	if _, err = s.Transition(ctx, in.Recipient, "any", 1, notify.StatusResolved); !errors.Is(err, notify.ErrRecipientErased) {
		t.Fatalf("workflow change on erased recipient: %v", err)
	}
	op := input("operator")
	op.Recipient.Audience = notify.AudienceOperator
	publish(t, s, op)
}

func TestOneErasedRecipientDoesNotBlockTheBatch(t *testing.T) {
	s, _, _ := database(t)
	ctx := t.Context()
	toBob := input("batch")
	toBob.Recipient.ID = bob
	if err := s.EraseRecipient(ctx, toBob.Recipient); err != nil {
		t.Fatal(err)
	}
	appOnly := input("batch-app")
	appOnly.Recipient.ID = carol
	appOnly.Visibility, appOnly.AppID = notify.VisibilityApp, "app-a"
	if err := s.EraseAppRecipient(ctx, appOnly.Recipient, "app-a"); err != nil {
		t.Fatal(err)
	}
	tenantWide := input("batch-tenant")
	tenantWide.Recipient.ID = carol
	batch := []notify.Mutation{{Input: input("batch"), Sequence: 1}, {Input: toBob, Sequence: 1}, {Input: appOnly, Sequence: 1}, {Input: tenantWide, Sequence: 1}}
	if err := s.Apply(ctx, batch); err != nil {
		t.Fatalf("an erased recipient refused the batch: %v", err)
	}
	if _, err := stored(ctx, s, input("batch")); err != nil {
		t.Fatalf("alice lost her notice to bob's erasure: %v", err)
	}
	if _, err := stored(ctx, s, toBob); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("erased bob received a notice: %v", err)
	}
	if _, err := stored(ctx, s, appOnly); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("app erasure admitted the app's notice: %v", err)
	}
	if _, err := stored(ctx, s, tenantWide); err != nil {
		t.Fatalf("app erasure blocked a tenant-wide notice: %v", err)
	}
}

func TestDirectoryDropsMissingAndDeletedRecipients(t *testing.T) {
	base, pool, schema := database(t)
	ctx := t.Context()
	deleted := input("obsolete")
	deleted.Recipient.ID = bob
	old := publish(t, base, deleted)
	queue := notify.Recipient{Audience: notify.AudienceOperator, ID: carol}
	erasedQueue := notify.Recipient{Audience: notify.AudienceOperator, ID: unlinked}
	if err := base.EraseRecipient(ctx, erasedQueue); err != nil {
		t.Fatal(err)
	}
	var asked []notify.Recipient
	s, err := New(pool, Config{Schema: schema, Scope: base.scope, Directory: func(_ context.Context, tx pgx.Tx, rs []notify.Recipient) (map[notify.Recipient]notify.RecipientState, error) {
		if tx == nil {
			t.Error("directory called without the receiving transaction")
		}
		asked = rs
		return map[notify.Recipient]notify.RecipientState{
			{Audience: notify.AudienceUser, ID: alice}: notify.RecipientActive,
			{Audience: notify.AudienceUser, ID: bob}:   notify.RecipientDeleted,
		}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	fresh := input("fresh")
	fresh.Recipient.ID = bob
	missing := input("missing")
	missing.Recipient.ID = unlinked
	toQueue := input("review")
	toQueue.Recipient = queue
	toErasedQueue := input("review")
	toErasedQueue.Recipient = erasedQueue
	batch := []notify.Mutation{
		{Input: input("active"), Sequence: 1},
		{Input: deleted, Sequence: 2, Withdrawn: true},
		{Input: fresh, Sequence: 1},
		{Input: missing, Sequence: 1},
		{Input: toQueue, Sequence: 1},
		{Input: toErasedQueue, Sequence: 1},
	}
	batch[0].Recipient.ID = strings.ToUpper(alice)
	if err := s.Apply(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if len(asked) != 3 || asked[0].ID > asked[1].ID || asked[1].ID > asked[2].ID || slices.ContainsFunc(asked, func(r notify.Recipient) bool { return r.Audience != notify.AudienceUser }) {
		t.Fatalf("directory asked for %+v, want the three canonical users in order", asked)
	}
	if _, err := stored(ctx, s, toQueue); err != nil {
		t.Fatalf("an operator queue the directory does not know was dropped: %v", err)
	}
	if _, err := stored(ctx, s, toErasedQueue); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("an erased operator queue received an item: %v", err)
	}
	if _, err := stored(ctx, s, input("active")); err != nil {
		t.Fatalf("active recipient: %v", err)
	}
	if n, err := stored(ctx, s, deleted); err != nil || !n.Withdrawn || n.ID != old.ID {
		t.Fatalf("deleted recipient kept an obsolete notice: %+v %v", n, err)
	}
	if _, err := stored(ctx, s, fresh); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("deleted recipient received a publication: %v", err)
	}
	if _, err := stored(ctx, s, missing); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("missing recipient received a publication: %v", err)
	}
}

func TestOldTransactionSnapshotCannotResurrectErasedRecipient(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(map[bool]string{false: "first-publication", true: "existing-recipient"}[existing], func(t *testing.T) {
			s, pool, _ := database(t)
			ctx := t.Context()
			in := input("delayed")
			if existing {
				publish(t, s, input("before"))
			}
			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			var count int
			if err = tx.QueryRow(ctx, `SELECT count(*) FROM `+s.table).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if err = s.EraseRecipient(ctx, in.Recipient); err != nil {
				t.Fatal(err)
			}
			if err = s.ApplyTx(ctx, tx, []notify.Mutation{{Input: in, Sequence: 1}}); err == nil {
				t.Fatal("old snapshot published after account erasure")
			}
		})
	}
}

func TestValidateIsReadOnlyAndRefusesEditedMigrations(t *testing.T) {
	_, pool, schema := database(t)
	ctx := t.Context()
	cfg := pool.Config()
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	read, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	if err := Validate(ctx, read, schema); err != nil {
		t.Fatal(err)
	}
	missing := schema + "_missing"
	if err := Validate(ctx, read, missing); err == nil {
		t.Fatal("missing schema accepted")
	}
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT to_regnamespace($1) IS NOT NULL`, missing).Scan(&exists); err != nil || exists {
		t.Fatalf("validation created missing schema: %t %v", exists, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE public.migrations SET content_sha256 = md5(content_sha256) WHERE app = $1 AND schema = $2`, App, schema); err != nil {
		t.Fatal(err)
	}
	if err := Validate(ctx, read, schema); !errors.Is(err, migratekit.ErrMigrationEdited) {
		t.Fatalf("edited migration accepted: %v", err)
	}
	if err := Migrate(ctx, pool, schema); !errors.Is(err, migratekit.ErrMigrationEdited) {
		t.Fatalf("edited migration migrated: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM public.migrations WHERE app = $1 AND schema = $2`, App, schema); err != nil {
		t.Fatal(err)
	}
	if err := Validate(ctx, read, schema); err == nil {
		t.Fatal("missing migration accepted")
	}
}

func explainPlan(t *testing.T, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	var plan strings.Builder
	if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
			return err
		}
		rows, err := tx.Query(t.Context(), `EXPLAIN `+query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				return err
			}
			plan.WriteString(line)
			plan.WriteByte('\n')
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	return plan.String()
}

func TestListRecipientsUsesPartialIndexes(t *testing.T) {
	s, pool, _ := database(t)
	ctx := t.Context()

	// Seed 1,000 notifications for alice so Postgres planner costs reflect a
	// non-trivial inbox: 950 dismissed+read, 30 visible+read, 20 visible+unread.
	base := time.Date(2026, 10, 11, 0, 0, 0, 0, time.UTC)
	if _, err := pool.Exec(ctx,
		`INSERT INTO `+s.recipients+` (scope, audience, recipient) VALUES ($1, 'user', $2) ON CONFLICT DO NOTHING`,
		s.scope, alice,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO `+s.table+` (
			scope, id, audience, recipient, source, source_scope, source_id,
			visibility, app_id, kind, data, status, action_requested,
			producer_revision, producer_hash, created_at, read_at, dismissed_at
		)
		SELECT
			$1, 'notif-' || lpad(g::text, 4, '0'), 'user', $2::uuid,
			'billing.example', 'merchant-1', 'item-' || lpad(g::text, 4, '0'),
			'tenant', '', 'payment.failed', '{}'::jsonb, 'open', true,
			1, decode(repeat('00', 32), 'hex'),
			$3::timestamptz + (g * interval '1 minute'),
			CASE WHEN g <= 980 THEN $3::timestamptz + (g * interval '1 minute') ELSE NULL END,
			CASE WHEN g <= 950 THEN $3::timestamptz + (g * interval '1 minute') ELSE NULL END
		FROM generate_series(1, 1000) AS g`,
		s.scope, alice, base,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE `+s.table); err != nil {
		t.Fatal(err)
	}

	// Verify active inbox returns 50 items and uses notifications_visible_idx.
	activePage, err := s.List(ctx, notify.User(alice), notify.ListOptions{Limit: 100})
	if err != nil || len(activePage.Items) != 50 {
		t.Fatalf("active inbox len=%d err=%v, want 50", len(activePage.Items), err)
	}
	qVisible, argsVisible := s.listRecipientsQuery([]string{string(notify.AudienceUser)}, []string{alice}, notify.ListOptions{Limit: 20}, cursor.Keyset{})
	planVisible := explainPlan(t, pool, qVisible, argsVisible...)
	if !strings.Contains(planVisible, "notifications_visible_idx") {
		t.Errorf("active inbox query did not use notifications_visible_idx:\n%s", planVisible)
	}

	// Verify unread inbox returns 20 items and uses notifications_unread_idx.
	unreadPage, err := s.List(ctx, notify.User(alice), notify.ListOptions{Limit: 100, UnreadOnly: true})
	if err != nil || len(unreadPage.Items) != 20 {
		t.Fatalf("unread inbox len=%d err=%v, want 20", len(unreadPage.Items), err)
	}
	qUnread, argsUnread := s.listRecipientsQuery([]string{string(notify.AudienceUser)}, []string{alice}, notify.ListOptions{Limit: 20, UnreadOnly: true}, cursor.Keyset{})
	planUnread := explainPlan(t, pool, qUnread, argsUnread...)
	if !strings.Contains(planUnread, "notifications_unread_idx") {
		t.Errorf("unread inbox query did not use notifications_unread_idx:\n%s", planUnread)
	}

	// Verify dismissed archive returns bounded page cleanly.
	dismissedPage, err := s.List(ctx, notify.User(alice), notify.ListOptions{Limit: 100, Dismissed: true})
	if err != nil || len(dismissedPage.Items) != 100 || dismissedPage.NextCursor == "" {
		t.Fatalf("dismissed archive len=%d next=%q err=%v, want 100 with cursor", len(dismissedPage.Items), dismissedPage.NextCursor, err)
	}
}
