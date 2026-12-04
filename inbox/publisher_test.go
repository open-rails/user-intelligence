package inbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
)

// An in-process publisher joins the producer's transaction on the inbox's
// database: it commits and rolls back with it, keeps its session state and
// opens no connection of its own.
func TestInProcessPublisherJoinsTheCallersTransaction(t *testing.T) {
	pool, schema := database(t)
	var connections atomic.Int32
	cfg := pool.Config()
	cfg.MaxConns = 1
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		connections.Add(1)
		return nil
	}
	single, err := pgxpool.NewWithConfig(t.Context(), cfg)
	must(t, err)
	t.Cleanup(single.Close)
	s := mount(t, inbox.Config{Pool: single, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments}},
		map[string]inbox.Viewer{"alice": {Scope: "tenant-a", UserID: alice}})
	sink := s.publisher("tenant-a", "comments")
	store, err := s.inbox.Store("tenant-a")
	must(t, err)
	listed := func() []string {
		t.Helper()
		page, err := store.List(t.Context(), notify.User(alice), notify.ListOptions{})
		must(t, err)
		out := make([]string, len(page.Items))
		for i, n := range page.Items {
			out[i] = n.Origin.ID
		}
		return out
	}
	must(t, single.Ping(t.Context()))
	before := connections.Load()

	tx, err := single.Begin(t.Context())
	must(t, err)
	_, err = tx.Exec(t.Context(), `SET LOCAL search_path = pg_catalog`)
	must(t, err)
	must(t, sink.Publish(t.Context(), []hnotify.Publication{notice(alice, "tx:rolled-back")}, tx))
	var searchPath string
	must(t, tx.QueryRow(t.Context(), `SELECT current_setting('search_path')`).Scan(&searchPath))
	if searchPath != "pg_catalog" {
		t.Fatalf("the publisher changed the caller's search_path to %q", searchPath)
	}
	must(t, tx.Rollback(t.Context()))
	if got := listed(); len(got) != 0 {
		t.Fatalf("a rolled-back publication escaped: %v", got)
	}
	tx, err = single.Begin(t.Context())
	must(t, err)
	must(t, sink.Publish(t.Context(), []hnotify.Publication{notice(alice, "tx:committed")}, tx))
	must(t, tx.Commit(t.Context()))
	publish(t, sink, notice(alice, "implicit"))
	if got := listed(); !slices.Equal(slices.Sorted(slices.Values(got)), []string{"implicit", "tx:committed"}) {
		t.Fatalf("listed %v", got)
	}
	if after := connections.Load(); after != before {
		t.Fatalf("publication opened %d more connections", after-before)
	}

	nul := notice(alice, "nul")
	nul.Data = json.RawMessage(`{"title":"a\u0000b"}`)
	if err := sink.Publish(t.Context(), []hnotify.Publication{nul}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("U+0000 in data was not refused at publication: %v", err)
	}
	var none pgx.Tx
	if err := sink.Publish(t.Context(), nil, none); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("a nil transaction was accepted: %v", err)
	}
	tx, err = single.Begin(t.Context())
	must(t, err)
	if err := sink.Withdraw(t.Context(), nil, tx, tx); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("two transactions were accepted: %v", err)
	}
	// A refused batch rolls back alone; the caller's own work commits. Here
	// comments is redeclared tenant-wide, which its app-visible notices refuse.
	_, err = tx.Exec(t.Context(), `CREATE TABLE `+pgx.Identifier{schema, "domain_marker"}.Sanitize()+` (id int)`)
	must(t, err)
	redeclared, err := inbox.New(inbox.Config{Pool: single, Schema: schema, AppID: "app-one",
		Producers: []inbox.Producer{{Name: "comments", Origin: comments.Origin, Visibility: notify.VisibilityTenant}}})
	must(t, err)
	widened, err := redeclared.Publisher("tenant-a", "comments")
	must(t, err)
	if err := widened.Publish(t.Context(), []hnotify.Publication{notice(alice, "tx:partial"), notice(alice, "implicit")}, tx); !errors.Is(err, hnotify.ErrConflict) {
		t.Fatalf("a conflicting batch returned %v", err)
	}
	must(t, tx.Commit(t.Context()))
	var markers int
	must(t, single.QueryRow(t.Context(), `SELECT count(*) FROM information_schema.tables WHERE table_schema=$1 AND table_name='domain_marker'`, schema).Scan(&markers))
	if got := listed(); markers != 1 || slices.Contains(got, "tx:partial") {
		t.Fatalf("a refused batch leaked an item (%v) or aborted the caller's work (%d)", got, markers)
	}
}

// An in-process producer's changes are ordered by its sequences, as remote
// ones are. An update replaces the notice in place and marks it unread unless
// the host keeps updates quiet. A withdrawal, even of a notice never
// published, hides it until a newer publication shows it again; an equal or
// older one changes nothing.
func TestInProcessPublisherOrdersBySequence(t *testing.T) {
	pool, schema := database(t)
	retrying := func(left int) hnotify.Publication {
		n := notice(alice, "subscription:7:payment_method_failed")
		n.Data = json.RawMessage(fmt.Sprintf(`{"retries_left":%d}`, left))
		return n
	}
	for _, c := range []struct {
		name  string
		quiet bool
	}{{"default", false}, {"quiet", true}} {
		t.Run(c.name, func(t *testing.T) {
			scope := "tenant-" + c.name
			s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", QuietUpdates: c.quiet, Producers: []inbox.Producer{billing}},
				map[string]inbox.Viewer{"alice": {Scope: scope, UserID: alice}})
			sink := s.publisher(scope, "billing")
			publish(t, sink, retrying(3))
			first := s.list("alice", "").Items[0]
			s.call("PUT", "/me/notifications/"+first.ID+"/read", "alice", nil).want(t, http.StatusOK, "")
			publish(t, sink, retrying(2))
			got := s.list("alice", "").Items
			if len(got) != 1 || got[0].ID != first.ID || string(got[0].Data) != `{"retries_left":2}` || (got[0].ReadAt == nil) == c.quiet {
				t.Fatalf("update (quiet %t): %+v", c.quiet, got)
			}
			stale := retrying(1)
			withdraw(t, sink, withdrawal(alice, first.Origin.ID), withdrawal(alice, "never-published"))
			publish(t, sink, stale)
			if got := s.list("alice", ""); len(got.Items) != 0 {
				t.Fatalf("withdrawn notices listed: %v", ids(got))
			}
			publish(t, sink, retrying(3), notice(alice, "never-published"))
			got = s.list("alice", "").Items
			if len(got) != 2 || got[0].ReadAt != nil || got[1].ReadAt != nil || !slices.ContainsFunc(got, func(n inbox.Notification) bool { return n.ID == first.ID }) {
				t.Fatalf("new problems after their withdrawals: %+v", got)
			}
		})
	}
}

// The host's directory decides who exists: a missing user receives nothing, a
// recoverably deleted one only withdrawals, so a restore revives nothing.
// Erasure removes an inbox and fences delayed publications; app erasure
// leaves tenant-wide notifications alone.
func TestDirectoryAndErasure(t *testing.T) {
	pool, schema := database(t)
	var mu sync.Mutex
	states := map[string]notify.RecipientState{alice: notify.RecipientActive, bob: notify.RecipientDeleted, dave: notify.RecipientActive}
	set := func(id string, state notify.RecipientState) {
		mu.Lock()
		defer mu.Unlock()
		states[id] = state
	}
	directory := func(_ context.Context, _ pgx.Tx, rs []notify.Recipient) (map[notify.Recipient]notify.RecipientState, error) {
		mu.Lock()
		defer mu.Unlock()
		out := map[notify.Recipient]notify.RecipientState{}
		for _, r := range rs {
			if state, ok := states[r.ID]; ok {
				out[r] = state
			}
		}
		return out, nil
	}
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Directory: directory, Producers: []inbox.Producer{comments, billing}},
		map[string]inbox.Viewer{
			"alice": {Scope: "tenant-a", UserID: alice}, "bob": {Scope: "tenant-a", UserID: bob},
			"carol": {Scope: "tenant-a", UserID: carol}, "dave": {Scope: "tenant-a", UserID: dave},
		})
	sink := s.publisher("tenant-a", "comments")
	store, err := s.inbox.Store("tenant-a")
	must(t, err)

	publish(t, sink, notice(alice, "hello"), notice(bob, "hello"), notice(carol, "hello"))
	for token, want := range map[string]int{"alice": 1, "bob": 0, "carol": 0} {
		if got := s.list(token, ""); len(got.Items) != want {
			t.Fatalf("%s has %v, want %d", token, ids(got), want)
		}
	}

	set(alice, notify.RecipientDeleted)
	withdraw(t, sink, withdrawal(alice, "hello"))
	set(alice, notify.RecipientActive)
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("a restore revived a withdrawn notification: %v", ids(got))
	}

	publish(t, sink, notice(alice, "before-erasure"))
	id := s.list("alice", "").Items[0].ID
	must(t, store.EraseRecipient(t.Context(), notify.User(alice)))
	publish(t, sink, notice(alice, "before-erasure"), notice(alice, "after-erasure"))
	if got := s.list("alice", "?dismissed=true"); len(got.Items) != 0 {
		t.Fatalf("an erased archive kept %v", ids(got))
	}
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("an erased inbox kept or received %v", ids(got))
	}
	s.call("GET", "/me/notifications/"+id, "alice", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)

	must(t, store.EraseAppRecipient(t.Context(), notify.User(dave), "app-one"))
	publish(t, sink, notice(dave, "app:reply"))
	publish(t, s.publisher("tenant-a", "billing"), notice(dave, "tenant:invoice"))
	if got := ids(s.list("dave", "")); !slices.Equal(got, []string{"tenant:invoice"}) {
		t.Fatalf("after app erasure dave has %v", got)
	}
}
