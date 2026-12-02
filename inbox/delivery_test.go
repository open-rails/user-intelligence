package inbox_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	riverkit "github.com/open-rails/helpers/river"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/river"
	riverqueue "github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

// parked leaves a failed job for an hour, so the test decides when it retries.
type parked struct{}

func (parked) NextRetry(*rivertype.JobRow) time.Time { return time.Now().Add(time.Hour) }

// lostResponse drops a 204 after the receiver committed, while lose is set.
type lostResponse struct{ lose atomic.Bool }

func (l *lostResponse) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && res.StatusCode == http.StatusNoContent && l.lose.Load() {
		res.Body.Close()
		return nil, errors.New("test: response lost after the receiver committed")
	}
	return res, err
}

// A producer in another process queues its batches in its own database; River
// delivers them to the mounted inbox's producer route, surviving rollback, a
// lost response and its replay.
func TestRemoteDeliveryThroughRiver(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pool, schema := database(t)
	riverSchema := "crm_river_" + strings.ToLower(rand.Text())
	dropAfter(t, pool, riverSchema)
	must(t, riverkit.ApplyMigrations(ctx, pool, riverkit.MigrationOptions{Schema: riverSchema}))
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments}}, map[string]inbox.Viewer{
		"alice":   {Scope: "tenant-a", UserID: alice},
		"service": {Scope: "tenant-a", Permissions: []string{publishComments}},
	})

	lost := &lostResponse{}
	destination := func(producer string) river.Transport {
		transport, err := river.Remote(river.RemoteConfig{BaseURL: s.url, Producer: producer, HTTPClient: &http.Client{Transport: lost},
			Token: func(context.Context) (string, error) { return "service", nil }})
		must(t, err)
		return transport
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	delivery, err := river.NewDelivery(pool, riverSchema, map[string]river.Transport{
		"accounts": destination("comments"),
		"refused":  destination("undeclared"),
	}, logger)
	must(t, err)
	sink, err := delivery.Publisher("accounts")
	must(t, err)
	jobs := func() (n int) {
		t.Helper()
		must(t, pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{riverSchema, "river_job"}.Sanitize()).Scan(&n))
		return n
	}

	tx, err := pool.Begin(ctx)
	must(t, err)
	must(t, sink.Publish(ctx, []notify.Publication{notice(alice, "queued:1", 1)}, tx))
	must(t, tx.Rollback(ctx))
	if n := jobs(); n != 0 {
		t.Fatalf("a rolled-back publication left %d jobs", n)
	}
	tx, err = pool.Begin(ctx)
	must(t, err)
	must(t, sink.Publish(ctx, []notify.Publication{notice(alice, "queued:1", 1)}, tx))
	must(t, tx.Commit(ctx))
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("a queued publication reached the inbox before delivery: %v", ids(got))
	}

	client, err := riverkit.New(ctx, pool, &riverqueue.Config{Schema: riverSchema, Logger: logger, RetryPolicy: parked{}}, delivery.RiverJobs())
	must(t, err)
	events, unsubscribe := client.Subscribe(riverqueue.EventKindJobCompleted, riverqueue.EventKindJobFailed, riverqueue.EventKindJobCancelled)
	defer unsubscribe()
	next := func(want riverqueue.EventKind) *rivertype.JobRow {
		t.Helper()
		select {
		case e := <-events:
			if e.Kind != want {
				t.Fatalf("job %d: %s (%v), want %s", e.Job.ID, e.Kind, e.Job.Errors, want)
			}
			return e.Job
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", want)
			return nil
		}
	}
	lost.lose.Store(true)
	must(t, client.Start(ctx))
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		must(t, client.Stop(stop))
	}()

	t.Run("a lost response replays without duplicating or resetting", func(t *testing.T) {
		failed := next(riverqueue.EventKindJobFailed)
		if failed.State != rivertype.JobStateRetryable {
			t.Fatalf("lost response left the job %s", failed.State)
		}
		got := s.list("alice", "")
		if len(got.Items) != 1 {
			t.Fatalf("the receiver did not commit before the response was lost: %v", ids(got))
		}
		id := got.Items[0].ID
		s.call("PUT", "/me/notifications/"+id+"/read", "alice", nil).want(t, http.StatusOK, "")
		lost.lose.Store(false)
		_, err := client.JobRetry(ctx, failed.ID)
		must(t, err)
		next(riverqueue.EventKindJobCompleted)
		got = s.list("alice", "")
		if len(got.Items) != 1 || got.Items[0].ID != id || got.Items[0].ReadAt == nil {
			t.Fatalf("replay duplicated or reset the notification: %+v", got)
		}
	})

	t.Run("a withdrawal delivered remotely disappears", func(t *testing.T) {
		must(t, sink.Withdraw(ctx, []notify.Withdrawal{withdrawal(alice, "queued:1", 2)}))
		next(riverqueue.EventKindJobCompleted)
		if got := s.list("alice", ""); len(got.Items) != 0 {
			t.Fatalf("withdrawn remotely, still listed: %v", ids(got))
		}
	})

	t.Run("the largest batch of HTML arrives whole", func(t *testing.T) {
		payload := json.RawMessage(`{"html":"` + strings.Repeat("<", 64<<10-len(`{"html":""}`)) + `"}`)
		large := make([]notify.Publication, notify.MaxMutations)
		for i := range large {
			large[i] = notice(alice, fmt.Sprintf("large:%d", i), 1)
			large[i].Data = payload
		}
		must(t, sink.Publish(ctx, large))
		next(riverqueue.EventKindJobCompleted)
		store, err := s.inbox.Store("tenant-a")
		must(t, err)
		page, err := store.List(ctx, notify.User(alice), notify.ListOptions{Limit: 100})
		must(t, err)
		if len(page.Items) != notify.MaxMutations {
			t.Fatalf("%d of %d delivered", len(page.Items), notify.MaxMutations)
		}
		if err := sink.Publish(ctx, append(large, large[0])); !errors.Is(err, notify.ErrInvalid) {
			t.Fatalf("an over-bound batch was queued: %v", err)
		}
		oversized := large[0]
		oversized.Data = json.RawMessage(`{"html":"` + strings.Repeat("<", 64<<10) + `"}`)
		if err := sink.Publish(ctx, []notify.Publication{oversized}); !errors.Is(err, notify.ErrInvalid) {
			t.Fatalf("an over-bound payload was queued: %v", err)
		}
	})

	t.Run("a conflicting batch is cancelled; a refused credential retries", func(t *testing.T) {
		conflict := notice(alice, "large:0", 1)
		must(t, sink.Publish(ctx, []notify.Publication{conflict}))
		if job := next(riverqueue.EventKindJobCancelled); !slices.ContainsFunc(job.Errors, func(e rivertype.AttemptError) bool { return strings.Contains(e.Error, "409") }) {
			t.Fatalf("cancelled for %v", job.Errors)
		}
		refused, err := delivery.Publisher("refused")
		must(t, err)
		must(t, refused.Publish(ctx, []notify.Publication{notice(alice, "refused:1", 1)}))
		if job := next(riverqueue.EventKindJobFailed); job.State != rivertype.JobStateRetryable {
			t.Fatalf("a refused credential left the job %s", job.State)
		}
	})
}
