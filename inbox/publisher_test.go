package inbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
	must(t, sink.Publish(t.Context(), []notify.Publication{notice(alice, "tx:rolled-back", 1)}, tx))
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
	must(t, sink.Publish(t.Context(), []notify.Publication{notice(alice, "tx:committed", 1)}, tx))
	must(t, tx.Commit(t.Context()))
	publish(t, sink, notice(alice, "implicit", 1))
	if got := listed(); !slices.Equal(slices.Sorted(slices.Values(got)), []string{"implicit", "tx:committed"}) {
		t.Fatalf("listed %v", got)
	}
	if after := connections.Load(); after != before {
		t.Fatalf("publication opened %d more connections", after-before)
	}

	nul := notice(alice, "nul", 1)
	nul.Data = json.RawMessage(`{"title":"a\u0000b"}`)
	if err := sink.Publish(t.Context(), []notify.Publication{nul}); !errors.Is(err, notify.ErrInvalid) {
		t.Fatalf("U+0000 in data was not refused at publication: %v", err)
	}
	var none pgx.Tx
	if err := sink.Publish(t.Context(), nil, none); !errors.Is(err, notify.ErrInvalid) {
		t.Fatalf("a nil transaction was accepted: %v", err)
	}
	tx, err = single.Begin(t.Context())
	must(t, err)
	if err := sink.Withdraw(t.Context(), nil, tx, tx); !errors.Is(err, notify.ErrInvalid) {
		t.Fatalf("two transactions were accepted: %v", err)
	}
	// A refused batch rolls back alone; the caller's own work commits.
	_, err = tx.Exec(t.Context(), `CREATE TABLE `+pgx.Identifier{schema, "domain_marker"}.Sanitize()+` (id int)`)
	must(t, err)
	conflict := notice(alice, "implicit", 1)
	conflict.Data = json.RawMessage(`{"title":"changed"}`)
	if err := sink.Publish(t.Context(), []notify.Publication{notice(alice, "tx:partial", 1), conflict}, tx); !errors.Is(err, notify.ErrConflict) {
		t.Fatalf("a conflicting batch returned %v", err)
	}
	must(t, tx.Commit(t.Context()))
	var markers int
	must(t, single.QueryRow(t.Context(), `SELECT count(*) FROM information_schema.tables WHERE table_schema=$1 AND table_name='domain_marker'`, schema).Scan(&markers))
	if got := listed(); markers != 1 || slices.Contains(got, "tx:partial") {
		t.Fatalf("a refused batch leaked an item (%v) or aborted the caller's work (%d)", got, markers)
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

	publish(t, sink, notice(alice, "hello", 1), notice(bob, "hello", 1), notice(carol, "hello", 1))
	for token, want := range map[string]int{"alice": 1, "bob": 0, "carol": 0} {
		if got := s.list(token, ""); len(got.Items) != want {
			t.Fatalf("%s has %v, want %d", token, ids(got), want)
		}
	}

	set(alice, notify.RecipientDeleted)
	withdraw(t, sink, withdrawal(alice, "hello", 2))
	set(alice, notify.RecipientActive)
	publish(t, sink, notice(alice, "hello", 1))
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("a restore revived a withdrawn notification: %v", ids(got))
	}

	publish(t, sink, notice(alice, "before-erasure", 1))
	id := s.list("alice", "").Items[0].ID
	must(t, store.EraseRecipient(t.Context(), notify.User(alice)))
	publish(t, sink, notice(alice, "before-erasure", 2), notice(alice, "after-erasure", 1))
	if got := s.list("alice", "?dismissed=true"); len(got.Items) != 0 {
		t.Fatalf("an erased archive kept %v", ids(got))
	}
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("an erased inbox kept or received %v", ids(got))
	}
	s.call("GET", "/me/notifications/"+id, "alice", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)

	must(t, store.EraseAppRecipient(t.Context(), notify.User(dave), "app-one"))
	publish(t, sink, notice(dave, "app:reply", 1))
	publish(t, s.publisher("tenant-a", "billing"), notice(dave, "tenant:invoice", 1))
	if got := ids(s.list("dave", "")); !slices.Equal(got, []string{"tenant:invoice"}) {
		t.Fatalf("after app erasure dave has %v", got)
	}
}
