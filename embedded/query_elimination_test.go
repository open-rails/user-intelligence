package embedded_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/recommend"
)

type spyVisitorLinkBehavior struct {
	*parityMemoryStore
	allLinksCalls  atomic.Int64
	userLinksCalls atomic.Int64
	lastUserID     string
	linksByUser    map[string][]activity.Link
}

func (s *spyVisitorLinkBehavior) ListVisitorLinks(_ context.Context, _ string, _ time.Time) ([]activity.Link, error) {
	s.allLinksCalls.Add(1)
	var all []activity.Link
	for _, ls := range s.linksByUser {
		all = append(all, ls...)
	}
	return all, nil
}

func (s *spyVisitorLinkBehavior) ListVisitorLinksByUser(_ context.Context, _ string, userID string) ([]activity.Link, error) {
	s.userLinksCalls.Add(1)
	s.lastUserID = userID
	return s.linksByUser[userID], nil
}

type spyActivityEvents struct {
	listCalls int
	lastLinks []activity.Link
}

func (s *spyActivityEvents) ListEvents(_ context.Context, _ string, _ behavior.ListEventsOptions, links []activity.Link) (behavior.EventPage, error) {
	s.listCalls++
	s.lastLinks = links
	return behavior.EventPage{Items: []behavior.Event{}}, nil
}

func (s *spyActivityEvents) HasMatchingEvent(_ context.Context, _ activity.HasMatchingEventQuery) (bool, error) {
	return false, nil
}

func (s *spyActivityEvents) SubjectsMatchingEvent(_ context.Context, _ activity.SubjectsMatchingEventQuery) ([]uuid.UUID, error) {
	return nil, nil
}

func (s *spyActivityEvents) SearchAnalytics(_ context.Context, _ string, _ behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	return behavior.SearchAnalyticsSummary{}, nil
}

func (s *spyActivityEvents) EventUsage(_ context.Context, _ string, _ behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	return behavior.EventUsageSummary{}, nil
}

func (s *spyActivityEvents) EvaluateFunnel(_ context.Context, _ journey.EvaluateFunnelParams, _ []activity.Link) (journey.EvaluatedFunnel, error) {
	return journey.EvaluatedFunnel{}, nil
}

func (s *spyActivityEvents) Conversions(_ context.Context, _ activity.ConversionsQuery) ([]activity.ConversionRecord, error) {
	return nil, nil
}

func (s *spyActivityEvents) Forget(_ context.Context, _ string, _ []uuid.UUID, _ string, _ []uuid.UUID) error {
	return nil
}

func TestSingleUserVisitorLinksNeverScanFullScope(t *testing.T) {
	ctx := t.Context()
	uid := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	acct := activity.SubjectUUID("site-a", uid, nil)
	anon := uuid.MustParse("11111111-1111-4111-8111-111111111111")

	mem := newParityMemoryStore(time.Now)
	beh := &spyVisitorLinkBehavior{
		parityMemoryStore: mem,
		linksByUser: map[string][]activity.Link{
			uid: {{Anonymous: anon, Account: acct}},
		},
	}
	actEvents := &spyActivityEvents{}
	rsStore := &memReadingStateStore{}

	// Seed profile so GetOutreachContext succeeds.
	_, err := mem.UpsertTraits(ctx, "site-a", uid, map[string]any{"tier": "pro"})
	if err != nil {
		t.Fatal(err)
	}

	eng, err := embedded.NewWithStores(embedded.Stores{
		Profiles:          mem,
		Behavior:          beh,
		ActivityEvents:    actEvents,
		ActivityForget:    actEvents,
		ReadingStateStore: rsStore,
	})
	if err != nil {
		t.Fatal(err)
	}
	c := eng.Scope("site-a")

	// 1. Single-user ListEvents must call ListVisitorLinksByUser, never ListVisitorLinks.
	if _, err := c.ListEvents(ctx, behavior.ListEventsOptions{UserID: uid, Limit: 10}); err != nil {
		t.Fatalf("ListEvents(user): %v", err)
	}
	if beh.allLinksCalls.Load() != 0 || beh.userLinksCalls.Load() != 1 {
		t.Fatalf("ListEvents(user): allLinks=%d userLinks=%d, want 0 and 1", beh.allLinksCalls.Load(), beh.userLinksCalls.Load())
	}
	if len(actEvents.lastLinks) != 1 || actEvents.lastLinks[0].Anonymous != anon {
		t.Fatalf("ListEvents(user) links = %+v, want [%s]", actEvents.lastLinks, anon)
	}

	// 2. ProfileSummary must call ListVisitorLinksByUser, never ListVisitorLinks.
	if _, err := c.ProfileSummary(ctx, uid, client.ProfileSummaryOptions{Limit: 10}); err != nil {
		t.Fatalf("ProfileSummary: %v", err)
	}
	if beh.allLinksCalls.Load() != 0 || beh.userLinksCalls.Load() != 2 {
		t.Fatalf("ProfileSummary: allLinks=%d userLinks=%d, want 0 and 2", beh.allLinksCalls.Load(), beh.userLinksCalls.Load())
	}

	// 3. GetOutreachContext must call ListVisitorLinksByUser, never ListVisitorLinks.
	if _, err := c.GetOutreachContext(ctx, uid, client.OutreachContextOptions{}); err != nil {
		t.Fatalf("GetOutreachContext: %v", err)
	}
	if beh.allLinksCalls.Load() != 0 || beh.userLinksCalls.Load() != 3 {
		t.Fatalf("GetOutreachContext: allLinks=%d userLinks=%d, want 0 and 3", beh.allLinksCalls.Load(), beh.userLinksCalls.Load())
	}

	// 4. DeleteReadingState (with ActivityForget) must call ListVisitorLinksByUser, never ListVisitorLinks.
	if err := c.DeleteReadingState(ctx, uid, "content-1"); err != nil {
		t.Fatalf("DeleteReadingState: %v", err)
	}
	if beh.allLinksCalls.Load() != 0 || beh.userLinksCalls.Load() != 4 {
		t.Fatalf("DeleteReadingState: allLinks=%d userLinks=%d, want 0 and 4", beh.allLinksCalls.Load(), beh.userLinksCalls.Load())
	}

	// 5. Scope-wide ListEvents (UserID == "") still calls ListVisitorLinks.
	if _, err := c.ListEvents(ctx, behavior.ListEventsOptions{Limit: 10}); err != nil {
		t.Fatalf("ListEvents(scope): %v", err)
	}
	if beh.allLinksCalls.Load() != 1 || beh.userLinksCalls.Load() != 4 {
		t.Fatalf("ListEvents(scope): allLinks=%d userLinks=%d, want 1 and 4", beh.allLinksCalls.Load(), beh.userLinksCalls.Load())
	}
}

type spyLinkAwareRecommender struct {
	recommend.Engine
	wiredFn func(ctx context.Context, scope, userID string) ([]activity.Link, error)
}

func (s *spyLinkAwareRecommender) SetUserVisitorLinkLister(fn func(ctx context.Context, scope, userID string) ([]activity.Link, error)) {
	s.wiredFn = fn
}

func TestRecommenderAutoWiresUserVisitorLinkLister(t *testing.T) {
	ctx := t.Context()
	uid := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	acct := activity.SubjectUUID("site-a", uid, nil)
	anon := uuid.MustParse("22222222-2222-4222-8222-222222222222")

	beh := &spyVisitorLinkBehavior{
		parityMemoryStore: newParityMemoryStore(time.Now),
		linksByUser: map[string][]activity.Link{
			uid: {{Anonymous: anon, Account: acct}},
		},
	}
	rec := &spyLinkAwareRecommender{}
	if _, err := embedded.NewWithStores(embedded.Stores{
		Behavior:  beh,
		Recommend: rec,
	}); err != nil {
		t.Fatal(err)
	}
	if rec.wiredFn == nil {
		t.Fatal("expected NewWithStores to auto-wire SetUserVisitorLinkLister")
	}
	got, err := rec.wiredFn(ctx, "site-a", uid)
	if err != nil || len(got) != 1 || got[0].Anonymous != anon {
		t.Fatalf("wiredFn returned (%+v, %v), want [%s]", got, err, anon)
	}
	if beh.allLinksCalls.Load() != 0 || beh.userLinksCalls.Load() != 1 {
		t.Fatalf("expected only ListVisitorLinksByUser called: all=%d user=%d", beh.allLinksCalls.Load(), beh.userLinksCalls.Load())
	}
}

type spyUpserterProfileStore struct {
	*parityMemoryStore
	upsertCalls       atomic.Int64
	upsertTraitsCalls atomic.Int64
	billingCalls      atomic.Int64
	consentCalls      atomic.Int64
	tzCalls           atomic.Int64
}

func (s *spyUpserterProfileStore) Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error) {
	s.upsertCalls.Add(1)
	var (
		p   profiles.Profile
		err error
	)
	if in.Traits != nil || (in.Billing == nil && in.Consent == nil && in.Timezone == nil) {
		p, err = s.parityMemoryStore.UpsertTraits(ctx, scope, userID, in.Traits)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Billing != nil {
		p, err = s.parityMemoryStore.UpdateBilling(ctx, scope, userID, *in.Billing)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Consent != nil {
		p, err = s.parityMemoryStore.SetConsent(ctx, scope, userID, *in.Consent)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Timezone != nil {
		p, err = s.parityMemoryStore.SetTimezone(ctx, scope, userID, *in.Timezone)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	return p, nil
}

func (s *spyUpserterProfileStore) UpsertTraits(ctx context.Context, scope, userID string, traits map[string]any) (profiles.Profile, error) {
	s.upsertTraitsCalls.Add(1)
	return s.parityMemoryStore.UpsertTraits(ctx, scope, userID, traits)
}

func (s *spyUpserterProfileStore) UpdateBilling(ctx context.Context, scope, userID string, b profiles.Billing) (profiles.Profile, error) {
	s.billingCalls.Add(1)
	return s.parityMemoryStore.UpdateBilling(ctx, scope, userID, b)
}

func (s *spyUpserterProfileStore) SetConsent(ctx context.Context, scope, userID string, c profiles.Consent) (profiles.Profile, error) {
	s.consentCalls.Add(1)
	return s.parityMemoryStore.SetConsent(ctx, scope, userID, c)
}

func (s *spyUpserterProfileStore) SetTimezone(ctx context.Context, scope, userID, tz string) (profiles.Profile, error) {
	s.tzCalls.Add(1)
	return s.parityMemoryStore.SetTimezone(ctx, scope, userID, tz)
}

func TestUpsertProfileUsesSingleUpsertCall(t *testing.T) {
	ctx := t.Context()
	uid := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	profStore := &spyUpserterProfileStore{parityMemoryStore: newParityMemoryStore(time.Now)}
	eng, err := embedded.NewWithStores(embedded.Stores{Profiles: profStore})
	if err != nil {
		t.Fatal(err)
	}
	p, err := eng.Scope("site-a").UpsertProfile(ctx, client.ProfileUpsert{
		UserID:   uid,
		Traits:   map[string]any{"locale": "en"},
		Billing:  &profiles.Billing{Status: "active", PlanKey: "pro", Active: true},
		Consent:  &profiles.Consent{EmailMarketing: true, ProactiveOutreach: true},
		Timezone: "America/Los_Angeles",
	})
	if err != nil {
		t.Fatalf("UpsertProfile: %v", err)
	}
	if p.Traits["locale"] != "en" || !p.Billing.Active || !p.Consent.EmailMarketing || p.Timezone != "America/Los_Angeles" {
		t.Fatalf("unexpected upserted profile: %+v", p)
	}
	if profStore.upsertCalls.Load() != 1 {
		t.Fatalf("expected 1 Upsert call, got %d", profStore.upsertCalls.Load())
	}
	if profStore.upsertTraitsCalls.Load() != 0 || profStore.billingCalls.Load() != 0 || profStore.consentCalls.Load() != 0 || profStore.tzCalls.Load() != 0 {
		t.Fatalf("expected 0 sequential per-field upsert calls, got traits=%d billing=%d consent=%d tz=%d",
			profStore.upsertTraitsCalls.Load(), profStore.billingCalls.Load(), profStore.consentCalls.Load(), profStore.tzCalls.Load())
	}
}
