package notify

import (
	"errors"
	"testing"
	"time"

	hnotify "github.com/open-rails/helpers/notify"
)

const alice = "e75c6e8f-7ef2-4489-a2d1-a798eecc8aba"

func TestValidateAllowsFutureKindsAndRejectsUnsafeShapes(t *testing.T) {
	base := Mutation{Input: Input{Recipient: Recipient{Audience: AudienceUser, ID: alice}, Origin: Origin{System: "app", Scope: "tenant", ID: "event"},
		Kind: "future.kind", CreatedAt: time.Now(), Visibility: VisibilityTenant}, Sequence: 1}
	valid, err := ValidateMutation(base)
	if err != nil || string(valid.Data) != "{}" {
		t.Fatalf("extensible kind: %+v %v", valid, err)
	}
	for name, change := range map[string]func(*Mutation){
		"unknown audience": func(v *Mutation) { v.Recipient.Audience = "all" },
		"empty origin":     func(v *Mutation) { v.Origin.Scope = "" },
		"NUL":              func(v *Mutation) { v.Origin.ID = "a\x00b" },
		"array":            func(v *Mutation) { v.Data = []byte(`[]`) },
		"null":             func(v *Mutation) { v.Data = []byte(`null`) },
		"resolved publish": func(v *Mutation) { v.Status = StatusResolved },
		"no visibility":    func(v *Mutation) { v.Visibility = "" },
		"app without ID":   func(v *Mutation) { v.Visibility = VisibilityApp },
		"tenant with app":  func(v *Mutation) { v.AppID = "app" },
		"zero sequence":    func(v *Mutation) { v.Sequence = 0 },
		"NUL in data":      func(v *Mutation) { v.Data = []byte(`{"a":["ok",{"b":"x\u0000y"}]}`) },
		"NUL in a key":     func(v *Mutation) { v.Data = []byte(`{"a\u0000":1}`) },
	} {
		t.Run(name, func(t *testing.T) {
			v := base
			change(&v)
			if _, err := ValidateMutation(v); !errors.Is(err, hnotify.ErrInvalid) {
				t.Fatalf("invalid input accepted: %v", err)
			}
		})
	}
}

func TestWithdrawalUsesOnlyExactIdentityAndSequence(t *testing.T) {
	mutation := Mutation{Input: Input{Recipient: Recipient{Audience: AudienceUser, ID: alice},
		Origin: Origin{System: "contentkit", Scope: "app", ID: "comment.reply:B"}, Visibility: VisibilityApp, AppID: "app", Kind: "ignored"},
		Sequence: 2, Withdrawn: true}
	withdrawn, err := ValidateMutation(mutation)
	if err != nil || withdrawn.Origin != mutation.Origin || withdrawn.Sequence != 2 || withdrawn.Kind != "" {
		t.Fatalf("withdrawal kept payload or lost identity: %+v %v", withdrawn, err)
	}
	mutation.Withdrawn, mutation.Kind = false, ""
	if _, err := ValidateMutation(mutation); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("active publication accepted without payload metadata: %v", err)
	}
}

// The store keeps a recipient under the spelling the producer contract gives it.
func TestOneRecipientIDRuleForPublisherAndStore(t *testing.T) {
	for _, id := range []string{alice, "E75C6E8F-7EF2-4489-A2D1-A798EECC8ABA", "{e75c6e8f-7ef2-4489-a2d1-a798eecc8aba}", "00000000-0000-0000-0000-000000000000", "site:customer-42", ""} {
		want, wantErr := hnotify.CanonicalID(id)
		r, err := ValidateRecipient(Recipient{Audience: AudienceUser, ID: id})
		if (err == nil) != (wantErr == nil) || err == nil && r.ID != want || err != nil && !errors.Is(err, hnotify.ErrInvalid) {
			t.Fatalf("%q: store %q %v, contract %q %v", id, r.ID, err, want, wantErr)
		}
	}
}

// Every change carries its producer's sequence; one batch names each notice
// once, whatever spelling of its recipient it uses.
func TestABatchNamesEachNoticeOnceWithItsSequence(t *testing.T) {
	created := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	upper := "E75C6E8F-7EF2-4489-A2D1-A798EECC8ABA"
	pubs, err := Publications([]hnotify.Publication{{RecipientID: alice, ID: "renewal:1", Sequence: 7, Kind: "payment_failed", CreatedAt: created},
		{RecipientID: alice, ID: "renewal:2", Sequence: 8, Kind: "payment_failed", CreatedAt: created}})
	if err != nil || len(pubs) != 2 || pubs[0].Sequence != 7 || pubs[1].Sequence != 8 || pubs[1].Withdrawn {
		t.Fatalf("publications: %+v %v", pubs, err)
	}
	if _, err := Publications([]hnotify.Publication{{RecipientID: alice, ID: "renewal:1", Sequence: 1, Kind: "payment_failed", CreatedAt: created},
		{RecipientID: upper, ID: "renewal:1", Sequence: 2, Kind: "payment_failed", CreatedAt: created}}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("a notice published twice in one batch: %v", err)
	}
	ws, err := Withdrawals([]hnotify.Withdrawal{{RecipientID: alice, ID: "renewal:1", Sequence: 9}})
	if err != nil || len(ws) != 1 || !ws[0].Withdrawn || ws[0].Sequence != 9 {
		t.Fatalf("withdrawals: %+v %v", ws, err)
	}
	if _, err := Withdrawals([]hnotify.Withdrawal{{RecipientID: upper, ID: "renewal:1", Sequence: 1}, {RecipientID: alice, ID: "renewal:1", Sequence: 2}}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("a notice withdrawn twice in one batch: %v", err)
	}
	if _, err := Publications([]hnotify.Publication{{RecipientID: alice, ID: "renewal:1", Kind: "payment_failed", CreatedAt: created}}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("a publication without a sequence: %v", err)
	}
	if _, err := Withdrawals([]hnotify.Withdrawal{{RecipientID: alice, ID: "renewal:1"}}); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("a withdrawal without a sequence: %v", err)
	}
}

func TestProducerBindingOwnsNamespace(t *testing.T) {
	p := Producer{Origin: OriginScope{System: "comments", Scope: "site"}, Visibility: VisibilityApp, AppID: "app-a"}
	in := Mutation{Input: Input{Recipient: Recipient{Audience: AudienceUser, ID: "E75C6E8F-7EF2-4489-A2D1-A798EECC8ABA"},
		Origin: Origin{ID: "reply:1"}, Kind: "comment.reply", CreatedAt: time.Now()}, Sequence: 1}
	bound, err := p.Bind([]Mutation{in})
	if err != nil {
		t.Fatal(err)
	}
	if got := bound[0]; got.Origin.System != "comments" || got.Origin.Scope != "site" || got.Visibility != VisibilityApp || got.AppID != "app-a" || got.Recipient.ID != alice {
		t.Fatalf("binding not applied: %+v", got)
	}
	for name, change := range map[string]func(*Mutation){
		"foreign system":   func(m *Mutation) { m.Origin.System = "billing" },
		"foreign scope":    func(m *Mutation) { m.Origin.Scope = "other" },
		"wider audience":   func(m *Mutation) { m.Visibility = VisibilityTenant },
		"other app":        func(m *Mutation) { m.AppID = "app-b" },
		"operator queue":   func(m *Mutation) { m.Recipient.Audience = AudienceOperator },
		"opaque recipient": func(m *Mutation) { m.Recipient.ID = "customer-42" },
	} {
		t.Run(name, func(t *testing.T) {
			m := in
			change(&m)
			if _, err := p.Bind([]Mutation{m}); !errors.Is(err, hnotify.ErrInvalid) {
				t.Fatalf("binding accepted: %v", err)
			}
		})
	}
	if _, err := p.Bind(make([]Mutation, hnotify.MaxMutations+1)); !errors.Is(err, hnotify.ErrInvalid) {
		t.Fatalf("oversized batch: %v", err)
	}
}

func TestMisconfiguredProducerIsNotABatchFault(t *testing.T) {
	in := Mutation{Input: Input{Recipient: Recipient{Audience: AudienceUser, ID: alice}, Origin: Origin{ID: "reply:1"}, Kind: "comment.reply", CreatedAt: time.Now()}, Sequence: 1}
	for name, p := range map[string]Producer{
		"no scope":        {Origin: OriginScope{System: "comments"}, Visibility: VisibilityTenant},
		"no system":       {Origin: OriginScope{Scope: "site"}, Visibility: VisibilityTenant},
		"no visibility":   {Origin: OriginScope{System: "comments", Scope: "site"}},
		"app without ID":  {Origin: OriginScope{System: "comments", Scope: "site"}, Visibility: VisibilityApp},
		"tenant with app": {Origin: OriginScope{System: "comments", Scope: "site"}, Visibility: VisibilityTenant, AppID: "app-a"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := p.Validate(); !errors.Is(err, ErrMisconfigured) || errors.Is(err, hnotify.ErrInvalid) {
				t.Fatalf("Validate: %v", err)
			}
			if _, err := p.Bind([]Mutation{in}); !errors.Is(err, ErrMisconfigured) || errors.Is(err, hnotify.ErrInvalid) {
				t.Fatalf("a receiver's configuration fault would cancel the batch: %v", err)
			}
		})
	}
}
