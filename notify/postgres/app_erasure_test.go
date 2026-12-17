package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/migratekit"
	"github.com/open-rails/user-intelligence/notify"
)

func TestAppErasurePreservesSharedInboxAndFencesReplay(t *testing.T) {
	s, pool, _ := database(t)
	ctx := t.Context()
	base := input("unused")
	makeInput := func(id string, v notify.Visibility, app string) notify.Input {
		in := base
		in.Origin = notify.Origin{System: "contentkit", Scope: "site", ID: id}
		in.Visibility, in.AppID = v, app
		return in
	}
	appA := makeInput("a", notify.VisibilityApp, "app-a")
	keep := []notify.Input{makeInput("b", notify.VisibilityApp, "app-b"), makeInput("tenant", notify.VisibilityTenant, ""), input("billing")}
	for _, in := range append([]notify.Input{appA}, keep...) {
		publish(t, s, in)
	}
	if err := s.EraseAppRecipient(ctx, base.Recipient, "app-a"); err != nil {
		t.Fatal(err)
	}
	page, err := s.List(ctx, base.Recipient, notify.ListOptions{})
	if err != nil || len(page.Items) != len(keep) {
		t.Fatalf("app erasure crossed inbox: %+v %v", page, err)
	}
	if err := s.Apply(ctx, []notify.Mutation{{Input: appA, Sequence: 2}}); err != nil {
		t.Fatalf("app replay must be dropped: %v", err)
	}
	if _, err := stored(ctx, s, appA); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("app replay recreated erased item: %v", err)
	}
	for _, in := range keep {
		if err := s.Apply(ctx, []notify.Mutation{{Input: in, Sequence: 2}}); err != nil {
			t.Fatalf("shared/sibling event fenced: %v", err)
		}
	}
	page, err = s.List(ctx, base.Recipient, notify.ListOptions{})
	if err != nil || len(page.Items) != len(keep) {
		t.Fatalf("shared/sibling items after replay: %+v %v", page, err)
	}
	var globallyErased bool
	if err := pool.QueryRow(ctx, `SELECT erased_at IS NOT NULL FROM `+s.recipients+` WHERE scope=$1 AND audience='user' AND recipient=$2`, s.scope, alice).Scan(&globallyErased); err != nil || globallyErased {
		t.Fatalf("app erasure became account erasure: %v %v", globallyErased, err)
	}
	if err := s.EraseRecipient(ctx, notify.Recipient{Audience: notify.AudienceUser, ID: bob}); err != nil {
		t.Fatal(err)
	}
	erased, err := s.AppErasedRecipients(ctx, notify.AudienceUser, "app-a", "", 10)
	if err != nil || len(erased) != 2 || erased[0].ID != alice || erased[1].ID != bob {
		t.Fatalf("erasure fences for app-a: %+v %v", erased, err)
	}
	if erased, err = s.AppErasedRecipients(ctx, notify.AudienceUser, "app-b", "", 10); err != nil || len(erased) != 1 || erased[0].ID != bob {
		t.Fatalf("erasure fences for app-b: %+v %v", erased, err)
	}
	if erased, err = s.AppErasedRecipients(ctx, notify.AudienceUser, "app-a", alice, 10); err != nil || len(erased) != 1 || erased[0].ID != bob {
		t.Fatalf("erasure fences after alice: %+v %v", erased, err)
	}
}

func TestAppErasureRejectsOldSnapshot(t *testing.T) {
	s, pool, _ := database(t)
	ctx := t.Context()
	in := input("old-snapshot")
	in.Visibility, in.AppID = notify.VisibilityApp, "app-a"
	publish(t, s, input("seed"))
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM `+s.table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if err := s.EraseAppRecipient(ctx, in.Recipient, "app-a"); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyTx(ctx, tx, []notify.Mutation{{Input: in, Sequence: 1}}); err == nil {
		t.Fatal("old snapshot bypassed app erasure")
	}
}

func TestMigrationUpgradeFrom0001AndAppErasedRecipientsPlan(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL inbox tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "crm_notify_upg_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})

	// 1. Apply ONLY 0001_notifications.up.sql.
	allMigs, err := chain.Load(schema)
	if err != nil {
		t.Fatal(err)
	}
	if len(allMigs) < 2 {
		t.Fatalf("expected at least 2 notify migrations, got %d", len(allMigs))
	}
	m, err := migratekit.NewPostgresFromPGXPool(pool, App)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.WithSchema(schema).WithImmutableMigrations().ApplyMigrations(t.Context(), allMigs[:1]); err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	// Seed pre-upgrade 0001 rows directly (simulating data written before the
	// 0002/0003 migrations): alice is BOTH app-erased (app-a) AND globally
	// erased; bob is globally erased; carol is app-erased (app-a).
	ident := pgx.Identifier{schema}.Sanitize()
	if _, err := pool.Exec(ctx, `
		INSERT INTO `+ident+`.notification_recipients (scope, audience, recipient, erased_at)
		VALUES
			('tenant-a', 'user', $1, clock_timestamp()),
			('tenant-a', 'user', $2, clock_timestamp()),
			('tenant-a', 'user', $3, NULL)
	`, alice, bob, carol); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO `+ident+`.notification_app_erasures (scope, audience, recipient, app_id)
		VALUES
			('tenant-a', 'user', $1, 'app-a'),
			('tenant-a', 'user', $2, 'app-a')
	`, alice, carol); err != nil {
		t.Fatal(err)
	}

	// 2. Upgrade to latest migrations (0002 + 0003) and validate.
	if err := Migrate(ctx, pool, schema); err != nil {
		t.Fatal(err)
	}
	if err := Validate(ctx, pool, schema); err != nil {
		t.Fatal(err)
	}
	s, err := New(pool, Config{Schema: schema, Scope: "tenant-a"})
	if err != nil {
		t.Fatal(err)
	}

	// 3. Verify deduplication (alice returned once) and pagination across UNION branches.
	page1, err := s.AppErasedRecipients(ctx, notify.AudienceUser, "app-a", "", 2)
	if err != nil || len(page1) != 2 || page1[0].ID != alice || page1[1].ID != bob {
		t.Fatalf("page1 = %+v err=%v, want [alice, bob]", page1, err)
	}
	page2, err := s.AppErasedRecipients(ctx, notify.AudienceUser, "app-a", page1[1].ID, 2)
	if err != nil || len(page2) != 1 || page2[0].ID != carol {
		t.Fatalf("page2 = %+v err=%v, want [carol]", page2, err)
	}

	// 4. Verify both 0002 indexes exist and are valid on the upgraded schema.
	// Note: creating an index right after HOT-updating notification_recipients can
	// set pg_index.indcheckxmin=true while sibling test packages hold an older
	// active XID, deferring planner use until those transactions end. The
	// planner EXPLAIN assertion therefore runs in TestAppErasedRecipientsPlan on
	// a freshly migrated schema where CREATE INDEX sees no pre-existing HOT chains.
	var validCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1
		  AND c.relname IN ('notification_recipients_erased_idx', 'notification_app_erasures_app_idx')
		  AND i.indisvalid
		  AND i.indisready`, schema).Scan(&validCount); err != nil {
		t.Fatal(err)
	}
	if validCount != 2 {
		t.Fatalf("expected 2 valid 0002 erasure indexes in schema %s, got %d", schema, validCount)
	}
}

func TestAppErasedRecipientsPlan(t *testing.T) {
	s, pool, schema := database(t)
	ctx := t.Context()

	if err := s.EraseAppRecipient(ctx, notify.User(alice), "app-a"); err != nil {
		t.Fatal(err)
	}
	if err := s.EraseRecipient(ctx, notify.User(alice)); err != nil {
		t.Fatal(err)
	}
	if err := s.EraseRecipient(ctx, notify.User(bob)); err != nil {
		t.Fatal(err)
	}
	if err := s.EraseAppRecipient(ctx, notify.User(carol), "app-a"); err != nil {
		t.Fatal(err)
	}

	// Seed sparse active recipients and ANALYZE so EXPLAIN deterministically
	// exercises the sparse-erasure production plan using BOTH new indexes.
	if _, err := pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s.notification_recipients (scope, audience, recipient)
		SELECT $1, 'user', md5(g::text)::uuid
		FROM generate_series(1, 2000) g
		ON CONFLICT DO NOTHING`, schema), s.scope); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf("VACUUM ANALYZE %s.notification_recipients", schema)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf("VACUUM ANALYZE %s.notification_app_erasures", schema)); err != nil {
		t.Fatal(err)
	}

	q, args := s.appErasedRecipientsQuery(notify.AudienceUser, "app-a", alice, 100)
	plan := explainPlan(t, pool, q, args...)
	if !strings.Contains(plan, "notification_recipients_erased_idx") {
		t.Errorf("AppErasedRecipients plan missing notification_recipients_erased_idx:\n%s", plan)
	}
	if !strings.Contains(plan, "notification_app_erasures_app_idx") {
		t.Errorf("AppErasedRecipients plan missing notification_app_erasures_app_idx:\n%s", plan)
	}
}
