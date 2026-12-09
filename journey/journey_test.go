package journey

import (
	"errors"
	"strings"
	"testing"
	"time"
)

const testUserA = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"

func TestEventKindSets(t *testing.T) {
	if len(BrowserEventKinds) != 4 {
		t.Fatalf("expected 4 browser kinds, got %d", len(BrowserEventKinds))
	}
	for _, k := range BrowserEventKinds {
		if !k.IsBrowser() || k.IsBilling() || !k.Valid() {
			t.Errorf("browser kind %q flags wrong", k)
		}
	}
	if len(BillingEventKinds) != 4 {
		t.Fatalf("expected 4 billing kinds, got %d", len(BillingEventKinds))
	}
	for _, k := range BillingEventKinds {
		if !k.IsBilling() || k.IsBrowser() || !k.Valid() {
			t.Errorf("billing kind %q flags wrong", k)
		}
	}
	if EventKind("exit_survey").Valid() {
		t.Error("unknown kind unexpectedly valid")
	}
}

func TestValidateAndHashVisitor(t *testing.T) {
	ts := time.Date(2026, 12, 6, 12, 30, 0, 123456789, time.FixedZone("EST", -5*3600))
	ev, err := Validate(EventInput{
		Scope:        " site-a ",
		OccurredAt:   ts,
		Kind:         KindCTAClicked,
		UserID:       strings.ToUpper(testUserA),
		VisitorToken: " visitor-token-0123456789 ",
		Country:      " us ",
		DeviceClass:  "Mobile",
		Path:         " /pricing ",
		ProductKey:   " pro-monthly ",
		Attribution: Attribution{
			Source:    " google ",
			Medium:    " cpc ",
			Campaign:  " launch ",
			Referrer:  " https://google.com ",
			Affiliate: " aff_1 ",
		},
		Properties: map[string]any{
			"cta":         "start_pro",
			"ship_method": "instant", // innocent key containing "ip" substring must be allowed
			"campus_plan": true,      // innocent key must be allowed
		},
	})
	if err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	if ev.Scope != "site-a" || ev.UserID != testUserA || ev.Country != "US" || ev.DeviceClass != DeviceMobile {
		t.Fatalf("unexpected normalized event: %+v", ev)
	}
	wantHash := HashVisitor("site-a", "visitor-token-0123456789")
	if ev.VisitorHash != wantHash || len(ev.VisitorHash) != 64 {
		t.Fatalf("hash = %q, want %q", ev.VisitorHash, wantHash)
	}
	if HashVisitor("site-a", "visitor-token-0123456789") == HashVisitor("site-b", "visitor-token-0123456789") {
		t.Fatal("visitor hash must be scope-salted")
	}
	if ev.OccurredAt.Location() != time.UTC || ev.OccurredAt.Nanosecond()%1000 != 0 {
		t.Fatalf("occurred_at not UTC microsecond truncated: %v", ev.OccurredAt)
	}
}

func TestValidateRejectsInvalidInputs(t *testing.T) {
	validBase := func() EventInput {
		return EventInput{
			Scope:        "site-a",
			Kind:         KindPageViewed,
			VisitorToken: "visitor-token-0001",
		}
	}

	cases := map[string]func(*EventInput){
		"empty scope":           func(in *EventInput) { in.Scope = "  " },
		"unknown kind":          func(in *EventInput) { in.Kind = "survey_submitted" },
		"no identity":           func(in *EventInput) { in.VisitorToken = ""; in.UserID = "" },
		"short visitor 1 char":  func(in *EventInput) { in.VisitorToken = "1" },
		"short visitor 15 byte": func(in *EventInput) { in.VisitorToken = "short-15-bytes!" },
		"visitor whitespace":    func(in *EventInput) { in.VisitorToken = "visitor token with spaces" },
		"invalid user uuid":     func(in *EventInput) { in.UserID = "not-a-uuid" },
		"bad country 3 letters": func(in *EventInput) { in.Country = "USA" },
		"bad country digits":    func(in *EventInput) { in.Country = "12" },
		"bad device class":      func(in *EventInput) { in.DeviceClass = "tablet" },
		"bad visitor hash":      func(in *EventInput) { in.VisitorToken = ""; in.VisitorHash = "deadbeef" },
		"mismatched hash":       func(in *EventInput) { in.VisitorHash = strings.Repeat("a", 64) },
		"raw ip in props":       func(in *EventInput) { in.Properties = map[string]any{"ip": "1.2.3.4"} },
		"client_ip in props":    func(in *EventInput) { in.Properties = map[string]any{"client-ip": "1.2.3.4"} },
		"nested remote_addr":    func(in *EventInput) { in.Properties = map[string]any{"meta": map[string]any{"remote_addr": "1.2.3.4"}} },
		"user_agent in props":   func(in *EventInput) { in.Properties = map[string]any{"User-Agent": "Mozilla/5.0"} },
		"oversized properties": func(in *EventInput) {
			in.Properties = map[string]any{"blob": strings.Repeat("x", MaxPropertiesBytes+10)}
		},
		"nul byte in path": func(in *EventInput) { in.Path = "/a\x00b" },
		"long attribution": func(in *EventInput) { in.Attribution.Source = strings.Repeat("a", MaxAttributionBytes+1) },
	}
	for name, mutate := range cases {
		in := validBase()
		mutate(&in)
		if _, err := Validate(in); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestClassifyDropoff(t *testing.T) {
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name   string
		events []Event
		want   string
	}{
		{
			name:   "paid user is not a dropoff",
			events: []Event{{Kind: KindPageViewed, OccurredAt: t0}, {Kind: KindCheckoutPaid, OccurredAt: t0.Add(time.Minute)}},
			want:   "",
		},
		{
			name:   "pre_checkout_bounce",
			events: []Event{{Kind: KindPageViewed, OccurredAt: t0}, {Kind: KindCTAClicked, OccurredAt: t0.Add(time.Second)}},
			want:   DropoffPreCheckoutBounce,
		},
		{
			name:   "login_wall_drop",
			events: []Event{{Kind: KindPageViewed, OccurredAt: t0}, {Kind: KindAuthStarted, OccurredAt: t0.Add(time.Second)}},
			want:   DropoffLoginWallDrop,
		},
		{
			name:   "auth_to_checkout_drop",
			events: []Event{{Kind: KindAuthStarted, OccurredAt: t0}, {Kind: KindAuthCompleted, OccurredAt: t0.Add(time.Second)}},
			want:   DropoffAuthToCheckoutDrop,
		},
		{
			name:   "checkout_not_opened",
			events: []Event{{Kind: KindCheckoutCreated, OccurredAt: t0}},
			want:   DropoffCheckoutNotOpened,
		},
		{
			name: "checkout_abandoned explicitly not opened",
			events: []Event{
				{Kind: KindCheckoutCreated, OccurredAt: t0},
				{Kind: KindCheckoutAbandoned, OccurredAt: t0.Add(time.Minute), Properties: map[string]any{"opened": false}},
			},
			want: DropoffCheckoutNotOpened,
		},
		{
			name: "checkout_opened_not_submitted via abandoned",
			events: []Event{
				{Kind: KindCheckoutCreated, OccurredAt: t0},
				{Kind: KindCheckoutAbandoned, OccurredAt: t0.Add(time.Minute)},
			},
			want: DropoffCheckoutOpenedNotSubmitted,
		},
		{
			name: "checkout_opened_not_submitted via created opened flag",
			events: []Event{
				{Kind: KindCheckoutCreated, OccurredAt: t0, Properties: map[string]any{"opened": true}},
			},
			want: DropoffCheckoutOpenedNotSubmitted,
		},
		{
			name: "payment_declined with cause and reason",
			events: []Event{
				{Kind: KindCheckoutCreated, OccurredAt: t0},
				{Kind: KindPaymentFailed, OccurredAt: t0.Add(time.Minute), Properties: map[string]any{
					"decline_cause":  "Customer",
					"decline_reason": "insufficient_funds",
				}},
			},
			want: "payment_declined:customer:insufficient_funds",
		},
	}

	for _, tc := range cases {
		if got := ClassifyDropoff(tc.events); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
