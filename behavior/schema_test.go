package behavior

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
)

func TestDefaultEventRulesCoverageAndSemantics(t *testing.T) {
	sc := DefaultSchema()

	// Verify content engagement & reading state rules.
	cases := []struct {
		event          Kind
		wantSignal     SignalKind
		wantAction     string
		wantSignVal    bool
		wantExclude    bool
		wantServerOnly bool
		wantReading    bool
		wantCompleted  bool
	}{
		{KindContentViewed, SignalView, "open", false, false, false, true, false},
		{"open", SignalView, "open", false, false, false, true, false},
		{KindContentProgress, SignalProgress, "progress", false, false, false, true, false},
		{"progress", SignalProgress, "progress", false, false, false, true, false},
		{KindContentCompleted, SignalProgress, "progress", false, false, false, true, true},
		{KindContentReacted, SignalPositive, "reaction", true, false, false, false, false},
		{"reaction", SignalPositive, "reaction", true, false, false, false, false},
		{KindContentFavorited, SignalPositive, "favorite", true, false, false, false, false},
		{"favorite", SignalPositive, "favorite", true, false, false, false, false},
		{KindContentHidden, SignalNegative, "hide", false, true, false, true, false},
		{"hide", SignalNegative, "hide", false, true, false, true, false},
		{KindSearchPerformed, SignalSearch, "search", false, false, false, false, false},
		{"search", SignalSearch, "search", false, false, false, false, false},
		{KindSearchResultClicked, SignalView, "open", false, false, false, false, false},
		{KindContentReported, SignalStep, "step", false, false, false, false, false},
		{KindPageViewed, SignalStep, "step", false, false, false, false, false},
		{KindPricingViewed, SignalStep, "step", false, false, false, false, false},
		{KindCTAClicked, SignalStep, "step", false, false, false, false, false},
		{KindAuthStarted, SignalStep, "step", false, false, false, false, false},
		{KindAuthCompleted, SignalStep, "step", false, false, false, false, false},
		{KindCheckoutStarted, SignalStep, "step", false, false, false, false, false},
		{KindCheckoutAbandoned, SignalStep, "step", false, false, false, false, false},
		{KindCheckoutCreated, SignalStep, "step", false, false, true, false, false},
		{KindCheckoutFailed, SignalStep, "step", false, false, true, false, false},
		{KindPaymentFailed, SignalStep, "step", false, false, true, false, false},
		{KindCheckoutCompleted, SignalConversion, "conversion", false, false, true, false, false},
		{KindCheckoutPaid, SignalConversion, "conversion", false, false, true, false, false},
		{KindPaymentSucceeded, SignalConversion, "conversion", false, false, true, false, false},
		{KindSubscriptionCreated, SignalConversion, "conversion", false, false, true, false, false},
		{KindSubscriptionRenewed, SignalConversion, "conversion", false, false, true, false, false},
		{KindCommercePurchase, SignalConversion, "conversion", false, false, true, false, false},
		{KindCommerceSubscriptionStart, SignalConversion, "conversion", false, false, true, false, false},
		{KindCommerceSubscriptionRenew, SignalConversion, "conversion", false, false, true, false, false},
		{KindCommerceSubscriptionCancel, SignalStep, "step", false, false, true, false, false},
		{KindCommercePaymentFailed, SignalStep, "step", false, false, true, false, false},
		{KindCommerceRefund, SignalStep, "step", false, false, true, false, false},
	}

	for _, tc := range cases {
		rule, ok := sc.Resolve(tc.event)
		if !ok {
			t.Fatalf("Resolve(%q) = false", tc.event)
		}
		if rule.Signal != tc.wantSignal ||
			rule.ResolvedAction() != tc.wantAction ||
			rule.SignFromValue != tc.wantSignVal ||
			rule.Exclude != tc.wantExclude ||
			rule.ServerOnly != tc.wantServerOnly ||
			rule.ExtractReadingState != tc.wantReading ||
			rule.Completed != tc.wantCompleted {
			t.Errorf("Resolve(%q) = %+v, want signal=%s action=%s sign=%v excl=%v serverOnly=%v rs=%v completed=%v",
				tc.event, rule, tc.wantSignal, tc.wantAction, tc.wantSignVal, tc.wantExclude, tc.wantServerOnly, tc.wantReading, tc.wantCompleted)
		}
	}

	// Unregistered valid event defaults to SignalStep when Strict == false.
	unreg, ok := sc.Resolve("custom.unregistered_event")
	if !ok || unreg.Signal != SignalStep || unreg.ResolvedAction() != "step" {
		t.Fatalf("unregistered resolve (non-strict) = %+v, ok=%v", unreg, ok)
	}

	// Unregistered valid event rejected when Strict == true, while built-ins still resolve.
	strictSC, err := NewSchema(SchemaSpec{Strict: true})
	if err != nil {
		t.Fatalf("NewSchema(strict): %v", err)
	}
	if _, ok := strictSC.Resolve("custom.unregistered_event"); ok {
		t.Fatal("expected strict schema to reject unregistered event")
	}
	if _, err := strictSC.CheckIngest("custom.unregistered_event", false); !errors.Is(err, ErrInvalid) {
		t.Fatalf("CheckIngest(strict unregistered) err = %v, want ErrInvalid", err)
	}
	if _, err := strictSC.CheckIngest(KindContentViewed, true); err != nil {
		t.Fatalf("CheckIngest(strict built-in content_viewed) err = %v", err)
	}
	if _, err := strictSC.CheckIngest(KindCheckoutPaid, true); !errors.Is(err, ErrForbidden) {
		t.Fatalf("CheckIngest(untrusted checkout_paid) err = %v, want ErrForbidden", err)
	}
	if _, err := strictSC.CheckIngest(KindCheckoutPaid, false); err != nil {
		t.Fatalf("CheckIngest(trusted checkout_paid) err = %v", err)
	}
	if _, err := strictSC.CheckIngest(KindCheckoutStarted, true); err != nil {
		t.Fatalf("CheckIngest(untrusted checkout_started) err = %v, want nil (ServerOnly=false)", err)
	}
}

func TestEventRuleValidationErrors(t *testing.T) {
	badRules := []struct {
		name string
		rule EventRule
	}{
		{"invalid kind", EventRule{Event: "BAD_EVENT", Signal: SignalStep}},
		{"invalid signal", EventRule{Event: "my_event", Signal: SignalKind("bogus")}},
		{"invalid action", EventRule{Event: "my_event", Signal: SignalStep, Action: "explode"}},
		{"NaN weight", EventRule{Event: "my_event", Signal: SignalView, Weight: math.NaN()}},
		{"Inf weight", EventRule{Event: "my_event", Signal: SignalView, Weight: math.Inf(1)}},
		{"weight > 100", EventRule{Event: "my_event", Signal: SignalView, Weight: 100.1}},
		{"weight < -100", EventRule{Event: "my_event", Signal: SignalNegative, Weight: -100.1}},
		{"positive signal negative weight", EventRule{Event: "my_event", Signal: SignalPositive, Weight: -1.0}},
		{"negative signal positive weight", EventRule{Event: "my_event", Signal: SignalNegative, Weight: 1.0}},
		{"exclude on non-negative", EventRule{Event: "my_event", Signal: SignalPositive, Exclude: true}},
		{"completed on non-progress", EventRule{Event: "my_event", Signal: SignalView, Completed: true}},
		{"extract_reading_state on conversion", EventRule{Event: "my_event", Signal: SignalConversion, ExtractReadingState: true}},
		{"extract_reading_state on reaction", EventRule{Event: "my_event", Signal: SignalPositive, Action: "reaction", ExtractReadingState: true}},
		{"property_map key > 64 bytes", EventRule{Event: "my_event", Signal: SignalProgress, PropertyMap: &PropertyMap{Current: strings.Repeat("a", 65)}}},
		{"property_map PII key", EventRule{Event: "my_event", Signal: SignalProgress, PropertyMap: &PropertyMap{Reason: "email"}}},
		{"property_map reserved _meta", EventRule{Event: "my_event", Signal: SignalProgress, PropertyMap: &PropertyMap{Domain: "_meta"}}},
	}

	for _, tc := range badRules {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ValidateEventRule(tc.rule); !errors.Is(err, ErrInvalid) {
				t.Fatalf("ValidateEventRule(%s) = %v, want ErrInvalid", tc.name, err)
			}
		})
	}

	// SignFromValue allows signed weight and resolves cleanly.
	if _, err := ValidateEventRule(EventRule{
		Event:         "vote_cast",
		Signal:        SignalPositive,
		Action:        "reaction",
		Weight:        2.5,
		SignFromValue: true,
		PropertyMap:   &PropertyMap{Value: "vote_dir", Reason: "vote_reason"},
	}); err != nil {
		t.Fatalf("valid SignFromValue rule rejected: %v", err)
	}

	// Max 256 custom rules enforced.
	tooMany := make([]EventRule, MaxCustomEventRules+1)
	for i := range tooMany {
		tooMany[i] = EventRule{Event: Kind(fmt.Sprintf("custom_ev_%03d", i)), Signal: SignalStep}
	}
	if _, err := NewSchema(SchemaSpec{Rules: tooMany}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("NewSchema(>256 rules) = %v, want ErrInvalid", err)
	}

	// Duplicate rules in SchemaSpec rejected.
	if _, err := ValidateSchemaSpec(SchemaSpec{Rules: []EventRule{
		{Event: "dup_ev", Signal: SignalStep},
		{Event: "dup_ev", Signal: SignalView},
	}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ValidateSchemaSpec(duplicate) = %v, want ErrInvalid", err)
	}
}

type memSchemaStore struct {
	mu    sync.Mutex
	specs map[string]SchemaSpec
	gets  int
	puts  int
}

func newMemSchemaStore() *memSchemaStore {
	return &memSchemaStore{specs: map[string]SchemaSpec{}}
}

func (m *memSchemaStore) GetSchema(_ context.Context, scope string) (SchemaSpec, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gets++
	if s, ok := m.specs[scope]; ok {
		return s, nil
	}
	return SchemaSpec{Rules: []EventRule{}}, nil
}

func (m *memSchemaStore) PutSchema(_ context.Context, scope string, spec SchemaSpec) (SchemaSpec, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.puts++
	norm, err := ValidateSchemaSpec(spec)
	if err != nil {
		return SchemaSpec{}, err
	}
	m.specs[scope] = norm
	return norm, nil
}

func TestSchemaRegistryCachingPersistenceAndClone(t *testing.T) {
	ctx := t.Context()
	store := newMemSchemaStore()
	reg := NewSchemaRegistry(store, nil)

	// Upsert custom rule persists and caches per scope.
	spec, err := reg.UpsertRules(ctx, "site-a", EventRule{
		Event:               "episode_watched",
		Signal:              SignalProgress,
		Weight:              2.0,
		ExtractReadingState: true,
		PropertyMap:         &PropertyMap{Current: "sec", Furthest: "max_sec", Length: "dur"},
	})
	if err != nil {
		t.Fatalf("UpsertRules: %v", err)
	}
	if len(spec.Rules) != 1 || spec.Rules[0].Event != "episode_watched" || store.puts != 1 {
		t.Fatalf("unexpected spec/puts: %+v puts=%d", spec, store.puts)
	}

	// Scope B stays isolated from Scope A.
	scB, err := reg.ForScope(ctx, "site-b")
	if err != nil {
		t.Fatalf("ForScope(site-b): %v", err)
	}
	rB, ok := scB.Resolve("episode_watched")
	if !ok || rB.Signal != SignalStep {
		t.Fatalf("site-b should not inherit site-a custom rule: %+v", rB)
	}

	// PutSpec replaces rules and toggles Strict.
	saved, err := reg.PutSpec(ctx, "site-a", SchemaSpec{
		Strict: true,
		Rules: []EventRule{
			{Event: "chapter_done", Signal: SignalProgress, Completed: true, ExtractReadingState: true},
		},
	})
	if err != nil {
		t.Fatalf("PutSpec: %v", err)
	}
	if !saved.Strict || len(saved.Rules) != 1 || saved.Rules[0].Event != "chapter_done" {
		t.Fatalf("PutSpec saved = %+v", saved)
	}

	// Reload from backing store after Invalidate.
	reg.Invalidate("site-a")
	scA, err := reg.ForScope(ctx, "site-a")
	if err != nil {
		t.Fatalf("ForScope after Invalidate: %v", err)
	}
	if !scA.Strict() {
		t.Fatal("reloaded schema should retain Strict=true")
	}
	if _, ok := scA.Resolve("episode_watched"); ok {
		t.Fatal("PutSpec should have replaced episode_watched in strict mode")
	}
	if r, ok := scA.Resolve("chapter_done"); !ok || !r.Completed {
		t.Fatalf("chapter_done rule after reload = %+v, ok=%v", r, ok)
	}

	// Clone independence.
	cloned := scA.Clone()
	cloned.SetStrict(false)
	if !scA.Strict() {
		t.Fatal("mutating Clone mutated original Schema")
	}
}
