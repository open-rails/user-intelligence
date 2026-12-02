package river

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	riverkit "github.com/open-rails/helpers/river"
	"github.com/open-rails/user-intelligence/notify"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	riverqueue "github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

const (
	alice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob   = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
	carol = "c3a0d6b1-0f4e-4a7b-8c2d-9e1f0a3b5c7d"
)

// retryOnce retries a first failure at once and parks later ones for an hour.
type retryOnce struct{}

func (retryOnce) NextRetry(job *rivertype.JobRow) time.Time {
	if job.Attempt < 2 {
		return time.Now().Add(10 * time.Millisecond)
	}
	return time.Now().Add(time.Hour)
}

func testPool(t *testing.T, ctx context.Context) (*pgxpool.Pool, string) {
	t.Helper()
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL River tests")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, dsn
}

func dropSchemas(t *testing.T, pool *pgxpool.Pool, schemas ...string) {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, schema := range schemas {
			if _, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
				t.Error(err)
			}
		}
	})
}

func publication(recipient, id string, revision int64, data string) notify.Publication {
	return notify.Publication{RecipientID: recipient, ID: id, Revision: revision, Kind: "comment.reply",
		Data: []byte(data), CreatedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
}

// TestDeliveryThroughRiver runs producers, the queue and a local transport over
// real PostgreSQL and a started River client.
func TestDeliveryThroughRiver(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	pool, _ := testPool(t, ctx)
	suffix := strings.ToLower(rand.Text())
	riverSchema, crmSchema := "crm_river_"+suffix, "crm_inbox_"+suffix
	dropSchemas(t, pool, riverSchema, crmSchema)
	if err := riverkit.ApplyMigrations(ctx, pool, riverkit.MigrationOptions{Schema: riverSchema}); err != nil {
		t.Fatal(err)
	}
	if err := notifypg.Migrate(ctx, pool, crmSchema); err != nil {
		t.Fatal(err)
	}
	store, err := notifypg.New(pool, notifypg.Config{Schema: crmSchema, Scope: "site"})
	if err != nil {
		t.Fatal(err)
	}
	producer := notify.Producer{Origin: notify.OriginScope{System: "comments", Scope: "site"}, Visibility: notify.VisibilityTenant}
	local := func(ctx context.Context, batch []notify.Mutation) error {
		bound, err := producer.Bind(batch)
		if err != nil {
			return err
		}
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return store.ApplyTx(ctx, tx, bound) })
	}
	accounts, err := notifypg.New(pool, notifypg.Config{Schema: crmSchema, Scope: "site", Directory: func(_ context.Context, _ pgx.Tx, rs []notify.Recipient) (map[notify.Recipient]notify.RecipientState, error) {
		return map[notify.Recipient]notify.RecipientState{{Audience: notify.AudienceUser, ID: alice}: notify.RecipientActive}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	var flakyCalls, refusedCalls atomic.Int32
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	delivery, err := NewDelivery(pool, riverSchema, map[string]Transport{
		"local": local,
		"flaky": func(ctx context.Context, batch []notify.Mutation) error {
			if flakyCalls.Add(1) == 1 {
				return errors.New("destination unavailable")
			}
			return local(ctx, batch)
		},
		"refused": func(context.Context, []notify.Mutation) error {
			refusedCalls.Add(1)
			return fmt.Errorf("%w: HTTP 403", ErrPermanent)
		},
		"malformed": func(context.Context, []notify.Mutation) error {
			return fmt.Errorf("%w: HTTP 400", notify.ErrInvalid)
		},
		"misconfigured": func(ctx context.Context, batch []notify.Mutation) error {
			// A deploy lost the producer's scope.
			_, err := notify.Producer{Origin: notify.OriginScope{System: "comments"}, Visibility: notify.VisibilityTenant}.Bind(batch)
			return err
		},
		"directory": func(ctx context.Context, batch []notify.Mutation) error {
			bound, err := producer.Bind(batch)
			if err != nil {
				return err
			}
			return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return accounts.ApplyTx(ctx, tx, bound) })
		},
	}, logger)
	if err != nil {
		t.Fatal(err)
	}
	client, err := riverkit.New(ctx, pool, &riverqueue.Config{Schema: riverSchema, Logger: logger, RetryPolicy: retryOnce{}}, delivery.RiverJobs())
	if err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := client.Subscribe(riverqueue.EventKindJobCompleted, riverqueue.EventKindJobFailed, riverqueue.EventKindJobCancelled)
	defer unsubscribe()
	publisher := func(name string) notify.Publisher {
		p, err := delivery.Publisher(name)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	next := func(want riverqueue.EventKind) *rivertype.JobRow {
		t.Helper()
		select {
		case e := <-events:
			if e.Kind != want || e.Job.Kind != Kind || e.Job.Queue != Queue {
				t.Fatalf("event %s for %s on %s, want %s for %s on %s", e.Kind, e.Job.Kind, e.Job.Queue, want, Kind, Queue)
			}
			return e.Job
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", want)
			return nil
		}
	}
	jobs := func() (n int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{riverSchema, "river_job"}.Sanitize()).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	retried := func() *rivertype.JobRow {
		t.Helper()
		next(riverqueue.EventKindJobFailed)
		job := next(riverqueue.EventKindJobFailed)
		if job.State != rivertype.JobStateRetryable || job.Attempt != 2 {
			t.Fatalf("job was not left to retry: state %s, attempt %d", job.State, job.Attempt)
		}
		return job
	}
	mentioning := func(recipient string) (n int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{riverSchema, "river_job"}.Sanitize()+` WHERE args::text LIKE '%'||$1||'%'`, recipient).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	inbox := func(recipient string) []notify.Item {
		t.Helper()
		page, err := store.List(ctx, notify.Recipient{Audience: notify.AudienceUser, ID: recipient}, notify.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return page.Items
	}

	t.Run("rollback drops the job", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := publisher("local").Publish(ctx, []notify.Publication{publication(alice, "rolled-back", 1, `{}`)}, tx); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if n := jobs(); n != 0 {
			t.Fatalf("rolled-back publication left %d jobs", n)
		}
	})
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := client.Stop(stop); err != nil {
			t.Error(err)
		}
	}()

	t.Run("an erased recipient never blocks the batch", func(t *testing.T) {
		if err := store.EraseRecipient(ctx, notify.Recipient{Audience: notify.AudienceUser, ID: bob}); err != nil {
			t.Fatal(err)
		}
		if err := publisher("local").Publish(ctx, []notify.Publication{
			publication(strings.ToUpper(alice), "reply:1", 1, `{"comment":"<b>hi</b>"}`),
			publication(bob, "reply:1", 1, `{"comment":"for an erased account"}`),
		}); err != nil {
			t.Fatal(err)
		}
		if job := next(riverqueue.EventKindJobCompleted); job.Attempt != 1 {
			t.Fatalf("delivery took %d attempts", job.Attempt)
		}
		got := inbox(alice)
		if len(got) != 1 || got[0].Origin != (notify.Origin{System: "comments", Scope: "site", ID: "reply:1"}) || string(got[0].Data) != `{"comment": "<b>hi</b>"}` {
			t.Fatalf("alice's inbox: %+v", got)
		}
		var bobs int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{crmSchema, "notifications"}.Sanitize()+` WHERE recipient=$1`, bob).Scan(&bobs); err != nil || bobs != 0 {
			t.Fatalf("erased bob has %d items: %v", bobs, err)
		}
	})

	t.Run("a transient failure retries", func(t *testing.T) {
		if err := publisher("flaky").Publish(ctx, []notify.Publication{publication(alice, "reply:2", 1, `{}`)}); err != nil {
			t.Fatal(err)
		}
		next(riverqueue.EventKindJobFailed)
		if job := next(riverqueue.EventKindJobCompleted); job.Attempt != 2 {
			t.Fatalf("retry completed on attempt %d", job.Attempt)
		}
		if got := inbox(alice); len(got) != 2 {
			t.Fatalf("retried notice missing: %+v", got)
		}
	})

	t.Run("a permanent transport failure cancels", func(t *testing.T) {
		if err := publisher("refused").Publish(ctx, []notify.Publication{publication(alice, "reply:3", 1, `{}`)}); err != nil {
			t.Fatal(err)
		}
		job := next(riverqueue.EventKindJobCancelled)
		if job.State != rivertype.JobStateCancelled || job.Attempt != 1 || refusedCalls.Load() != 1 {
			t.Fatalf("permanent failure was retried: state %s, attempt %d, calls %d", job.State, job.Attempt, refusedCalls.Load())
		}
	})

	t.Run("a conflicting revision cancels", func(t *testing.T) {
		if err := publisher("local").Publish(ctx, []notify.Publication{publication(alice, "reply:1", 1, `{"comment":"edited under the same revision"}`)}); err != nil {
			t.Fatal(err)
		}
		if job := next(riverqueue.EventKindJobCancelled); job.Attempt != 1 {
			t.Fatalf("conflict was retried: attempt %d", job.Attempt)
		}
		if err := publisher("local").Withdraw(ctx, []notify.Withdrawal{{RecipientID: alice, ID: "reply:1", Revision: 2}}); err != nil {
			t.Fatal(err)
		}
		next(riverqueue.EventKindJobCompleted)
		if got := inbox(alice); len(got) != 1 || got[0].Origin.ID != "reply:2" {
			t.Fatalf("withdrawal through the queue: %+v", got)
		}
	})

	t.Run("a rejected batch cancels", func(t *testing.T) {
		if err := publisher("malformed").Publish(ctx, []notify.Publication{publication(alice, "reply:4", 1, `{}`)}); err != nil {
			t.Fatal(err)
		}
		if job := next(riverqueue.EventKindJobCancelled); job.Attempt != 1 {
			t.Fatalf("rejected batch was retried: attempt %d", job.Attempt)
		}
	})

	t.Run("a misconfigured receiver retries", func(t *testing.T) {
		if err := publisher("misconfigured").Publish(ctx, []notify.Publication{publication(alice, "reply:5", 1, `{}`)}); err != nil {
			t.Fatal(err)
		}
		retried()
	})

	var parked *rivertype.JobRow
	t.Run("a destination this node lacks retries", func(t *testing.T) {
		newer, err := NewDelivery(pool, riverSchema, map[string]Transport{"archive": local}, logger)
		if err != nil {
			t.Fatal(err)
		}
		archive, err := newer.Publisher("archive")
		if err != nil {
			t.Fatal(err)
		}
		if err := archive.Publish(ctx, []notify.Publication{publication(alice, "reply:6", 1, `{}`), publication(carol, "reply:6", 1, `{}`)}); err != nil {
			t.Fatal(err)
		}
		parked = retried()
	})

	t.Run("a directory-backed store delivers", func(t *testing.T) {
		if err := publisher("directory").Publish(ctx, []notify.Publication{publication(alice, "dir:1", 1, `{}`), publication(carol, "dir:1", 1, `{}`)}); err != nil {
			t.Fatal(err)
		}
		next(riverqueue.EventKindJobCompleted)
		if got := inbox(alice); len(got) != 2 || got[0].Origin.ID != "dir:1" && got[1].Origin.ID != "dir:1" {
			t.Fatalf("the directory's active user missed the notice: %+v", got)
		}
		if got := inbox(carol); len(got) != 0 {
			t.Fatalf("a user the directory does not know received %+v", got)
		}
	})

	t.Run("erasure purges the queue", func(t *testing.T) {
		before := jobs()
		if mentioning(alice) == 0 || parked == nil {
			t.Fatal("no queued payload to erase")
		}
		if err := delivery.EraseRecipient(ctx, strings.ToUpper(alice)); err != nil {
			t.Fatal(err)
		}
		if n := mentioning(alice); n != 0 {
			t.Fatalf("%d jobs still hold the erased recipient", n)
		}
		if n := jobs(); n != before {
			t.Fatalf("erasure removed jobs: %d of %d left", n, before)
		}
		var mutations []notify.Mutation
		if err := pool.QueryRow(ctx, `SELECT args->'mutations' FROM `+pgx.Identifier{riverSchema, "river_job"}.Sanitize()+` WHERE id=$1`, parked.ID).Scan(&mutations); err != nil {
			t.Fatal(err)
		}
		if len(mutations) != 1 || mutations[0].Recipient.ID != carol {
			t.Fatalf("a pending job lost other recipients: %+v", mutations)
		}
		if mentioning(bob) == 0 {
			t.Fatal("erasure removed another recipient's finished delivery")
		}
	})
}

// TestFleetMustReachTheProducerDatabase checks that a River fleet on another
// database, which could never see the producers' jobs, is refused.
func TestFleetMustReachTheProducerDatabase(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool, dsn := testPool(t, ctx)
	alias, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer alias.Close()
	if err := requireSameDatabase(ctx, pool, alias); err != nil {
		t.Fatalf("a second pool on the same database was refused: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConnConfig.Database == "postgres" {
		t.Skip("run the tests in a database other than postgres")
	}
	// The maintenance database stands in for a fleet on another database.
	cfg.ConnConfig.Database = "postgres"
	other, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := requireSameDatabase(ctx, pool, other); err == nil {
		t.Fatal("a pool on another database was accepted")
	}
	delivery, err := NewDelivery(pool, "public", map[string]Transport{"local": func(context.Context, []notify.Mutation) error { return nil }}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := riverkit.New(ctx, other, &riverqueue.Config{Schema: "public"}, delivery.RiverJobs()); err == nil {
		t.Fatal("composed a fleet that cannot see the producers' jobs")
	}
}

func TestPublisherRejectsInvalidBatchesBeforeEnqueue(t *testing.T) {
	d := &Delivery{targets: map[string]Transport{"local": func(context.Context, []notify.Mutation) error {
		t.Fatal("publication must queue rather than call transport")
		return nil
	}}}
	if _, err := d.Publisher("not-configured"); err == nil {
		t.Fatal("missing destination was accepted")
	}
	p, err := d.Publisher("local")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(t.Context(), nil); err != nil {
		t.Fatalf("empty batches should need no database, got %v", err)
	}
	var absent pgx.Tx
	if err := p.Publish(t.Context(), nil, absent); !errors.Is(err, notify.ErrInvalid) {
		t.Fatalf("nil transaction was accepted, got %v", err)
	}
	if err := p.Withdraw(t.Context(), make([]notify.Withdrawal, notify.MaxMutations+1)); !errors.Is(err, notify.ErrInvalid) {
		t.Fatalf("oversized batch was accepted, got %v", err)
	}
	if err := p.Publish(t.Context(), []notify.Publication{publication("customer-42", "x", 1, `{}`)}); !errors.Is(err, notify.ErrInvalid) {
		t.Fatalf("non-UUID recipient was accepted, got %v", err)
	}
}
