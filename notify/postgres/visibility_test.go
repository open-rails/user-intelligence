package postgres

import (
	"errors"
	"testing"
	"time"

	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/notify"
)

func TestAppViewSeparatesVisibilityFromOriginAndPreservesSharedItem(t *testing.T) {
	all, pool, schema := database(t)
	ctx := t.Context()
	user := input("id").Recipient
	var sequence int
	publishAs := func(id string, v notify.Visibility, app string) notify.Item {
		t.Helper()
		n := input(id)
		sequence++
		n.CreatedAt = n.CreatedAt.Add(time.Duration(sequence) * time.Second)
		n.Visibility, n.AppID = v, app
		return publish(t, all, n)
	}
	shared := publishAs("shared", notify.VisibilityTenant, "")
	own := publishAs("own", notify.VisibilityApp, "a")
	sibling := publishAs("sibling", notify.VisibilityApp, "b")
	newView := func(app string) *Store {
		t.Helper()
		s, err := New(pool, Config{Schema: schema, Scope: "tenant-a", AppID: app})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	a, b := newView("a"), newView("b")
	page, err := a.List(ctx, user, notify.ListOptions{Limit: 1})
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != own.ID || page.NextCursor == "" {
		t.Fatalf("first page %+v %v", page, err)
	}
	if _, err := b.List(ctx, user, notify.ListOptions{Limit: 1, Cursor: page.NextCursor}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("cursor crossed app: %v", err)
	}
	page, err = a.List(ctx, user, notify.ListOptions{Limit: 100})
	if err != nil || len(page.Items) != 2 {
		t.Fatalf("a visibility %+v %v", page, err)
	}
	for _, n := range page.Items {
		if n.ID != own.ID && n.ID != shared.ID {
			t.Fatalf("app view showed a sibling app %+v", n)
		}
	}
	for _, get := range []func() (notify.Item, error){
		func() (notify.Item, error) { return a.Get(ctx, user, sibling.ID) },
		func() (notify.Item, error) { return a.SetRead(ctx, user, sibling.ID, true) },
		func() (notify.Item, error) { return a.SetDismissed(ctx, user, sibling.ID, true) },
		func() (notify.Item, error) {
			return a.Transition(ctx, user, sibling.ID, sibling.Revision, notify.StatusResolved)
		},
	} {
		if _, err := get(); !errors.Is(err, notify.ErrNotFound) {
			t.Fatalf("sibling mutation escaped view: %v", err)
		}
	}
	if err := a.Apply(ctx, []notify.Mutation{{Input: sibling.Input, Sequence: 2}}); !errors.Is(err, notify.ErrMisconfigured) || errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("app view wrote a sibling app's item, or blamed the batch: %v", err)
	}
	unbound := sibling.Input
	unbound.Origin.System, unbound.Origin.Scope, unbound.Visibility, unbound.AppID = "", "", "", ""
	if err := all.Apply(ctx, []notify.Mutation{{Input: unbound, Sequence: 2}}); !errors.Is(err, notify.ErrMisconfigured) || errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("an unbound batch was blamed on the producer: %v", err)
	}
	if _, err := a.SetRead(ctx, user, shared.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := b.SetDismissed(ctx, user, shared.ID, true); err != nil {
		t.Fatal(err)
	}
	got, err := a.Get(ctx, user, shared.ID)
	if err != nil || got.ReadAt == nil || got.DismissedAt == nil {
		t.Fatalf("shared item %+v %v", got, err)
	}
	if err := b.EraseRecipient(ctx, user); err != nil {
		t.Fatal(err)
	}
	if err := a.Apply(ctx, []notify.Mutation{{Input: own.Input, Sequence: 2}}); err != nil {
		t.Fatal(err)
	}
	if _, err := stored(ctx, a, own.Input); !errors.Is(err, notify.ErrNotFound) {
		t.Fatalf("tenant erasure did not fence apps: %v", err)
	}
}

func TestExplicitVisibilityIsImmutableOnReplay(t *testing.T) {
	s, _, _ := database(t)
	ctx := t.Context()
	in := input("classified")
	in.Visibility, in.AppID = notify.VisibilityApp, "a"
	first := publish(t, s, in)
	replay := publish(t, s, in)
	if replay.ID != first.ID || replay.Visibility != notify.VisibilityApp || replay.AppID != "a" {
		t.Fatalf("replay %+v", replay)
	}
	in.AppID = "b"
	if err := s.Apply(ctx, []notify.Mutation{{Input: in, Sequence: 2}}); !errors.Is(err, hnotify.ErrConflict) {
		t.Fatalf("replay changed apps: %v", err)
	}
	in.Visibility, in.AppID = notify.VisibilityTenant, ""
	if err := s.Apply(ctx, []notify.Mutation{{Input: in, Sequence: 2}}); !errors.Is(err, hnotify.ErrConflict) {
		t.Fatalf("replay broadened visibility: %v", err)
	}
}
