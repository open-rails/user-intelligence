package postgres

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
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
