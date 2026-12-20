package client_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/recommend"
	"github.com/open-rails/user-intelligence/server"
)

const (
	aliceID   = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	scopeMain = "site-main"
	svcSecret = "ui_svc_secret_wire_test_1"
)

// Minimal in-memory backend implementing server store interfaces for E2E wire tests.
type wireStore struct {
	mu        sync.Mutex
	profiles  map[string]profiles.Profile
	erased    map[string]bool
	behavior  []behavior.Event
	behLinks  map[string]string
	catalog   *catalog.MemoryStore
	feedback  []feedback.Answer
	questions map[string]polls.Question
	votes     map[string]map[string][]string
}

func newWireStore() *wireStore {
	return &wireStore{
		profiles:  map[string]profiles.Profile{},
		erased:    map[string]bool{},
		behLinks:  map[string]string{},
		catalog:   catalog.NewMemoryStore(),
		questions: map[string]polls.Question{},
		votes:     map[string]map[string][]string{},
	}
}

func (w *wireStore) Get(_ context.Context, scope, userID string) (profiles.Profile, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p, ok := w.profiles[scope+":"+userID]
	if !ok {
		return profiles.Profile{}, profiles.ErrNotFound
	}
	return p, nil
}

func (w *wireStore) Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error) {
	var (
		p   profiles.Profile
		err error
	)
	if in.Traits != nil || (in.Billing == nil && in.Consent == nil && in.Timezone == nil) {
		p, err = w.UpsertTraits(ctx, scope, userID, in.Traits)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Billing != nil {
		p, err = w.UpdateBilling(ctx, scope, userID, *in.Billing)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Consent != nil {
		p, err = w.SetConsent(ctx, scope, userID, *in.Consent)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Timezone != nil {
		cleanTZ, terr := profiles.ValidateTimezone(*in.Timezone)
		if terr != nil {
			return profiles.Profile{}, terr
		}
		w.mu.Lock()
		k := scope + ":" + userID
		if w.erased[k] {
			w.mu.Unlock()
			return profiles.Profile{}, profiles.ErrErased
		}
		p = w.profiles[k]
		p.Scope = scope
		p.UserID = userID
		p.Timezone = cleanTZ
		p.UpdatedAt = time.Now().UTC()
		w.profiles[k] = p
		w.mu.Unlock()
	}
	return p, nil
}

func (w *wireStore) UpsertTraits(_ context.Context, scope, userID string, traits map[string]any) (profiles.Profile, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	k := scope + ":" + userID
	if w.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	now := time.Now().UTC()
	p := w.profiles[k]
	p.Scope = scope
	p.UserID = userID
	if p.CreatedAt.IsZero() {
		p.CreatedAt = now
	}
	p.UpdatedAt = now
	if len(traits) > 0 {
		if p.Traits == nil {
			p.Traits = map[string]any{}
		}
		for tk, tv := range traits {
			p.Traits[tk] = tv
		}
	}
	w.profiles[k] = p
	return p, nil
}

func (w *wireStore) UpdateBilling(_ context.Context, scope, userID string, b profiles.Billing) (profiles.Profile, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	k := scope + ":" + userID
	if w.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	p := w.profiles[k]
	p.Scope = scope
	p.UserID = userID
	p.Billing = b
	p.UpdatedAt = time.Now().UTC()
	w.profiles[k] = p
	return p, nil
}

func (w *wireStore) SetConsent(_ context.Context, scope, userID string, c profiles.Consent) (profiles.Profile, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	k := scope + ":" + userID
	if w.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	p := w.profiles[k]
	p.Scope = scope
	p.UserID = userID
	p.Consent = c
	p.UpdatedAt = time.Now().UTC()
	w.profiles[k] = p
	return p, nil
}

func (w *wireStore) EraseUser(_ context.Context, scope, userID string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	k := scope + ":" + userID
	now := time.Now().UTC()
	w.erased[k] = true
	p := w.profiles[k]
	p.Scope = scope
	p.UserID = userID
	p.Traits = nil
	p.Billing = profiles.Billing{}
	p.Consent = profiles.Consent{}
	p.ErasedAt = &now
	w.profiles[k] = p
	return nil
}

func (w *wireStore) Record(_ context.Context, in behavior.EventInput) (behavior.Event, error) {
	ev, err := behavior.Validate(in)
	if err != nil {
		return behavior.Event{}, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	ev.ID = uuid.NewString()
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	w.behavior = append(w.behavior, ev)
	return ev, nil
}

func (w *wireStore) RecordBatch(ctx context.Context, inputs []behavior.EventInput) ([]behavior.Event, error) {
	out := make([]behavior.Event, 0, len(inputs))
	for _, in := range inputs {
		ev, err := w.Record(ctx, in)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

func (w *wireStore) Identify(_ context.Context, scope, userID, visitorToken string) (int64, error) {
	h := behavior.HashVisitor(scope, visitorToken)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.behLinks[scope+":"+hex.EncodeToString(h)] = userID
	var n int64
	for i := range w.behavior {
		if w.behavior[i].Scope == scope && w.behavior[i].UserID == "" && bytes.Equal(w.behavior[i].VisitorHash, h) {
			w.behavior[i].UserID = userID
			n++
		}
	}
	return n, nil
}

func (w *wireStore) ListByUser(_ context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := []behavior.Event{}
	for i := len(w.behavior) - 1; i >= 0; i-- {
		ev := w.behavior[i]
		if ev.Scope != scope || ev.UserID != userID {
			continue
		}
		out = append(out, ev)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			break
		}
	}
	return out, nil
}

func (w *wireStore) RecentSubjects(_ context.Context, scope, userID, _ string, _ []behavior.Kind, _ int) ([]behavior.RecentSubject, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := []behavior.RecentSubject{}
	for _, ev := range w.behavior {
		if ev.Scope == scope && ev.UserID == userID && ev.Subject != nil {
			out = append(out, behavior.RecentSubject{
				Subject:        *ev.Subject,
				LastEvent:      ev.Event,
				EventCount:     1,
				LastOccurredAt: ev.OccurredAt,
			})
		}
	}
	return out, nil
}

func (w *wireStore) ListByVisitor(_ context.Context, scope, visitorToken string, _ behavior.ListOptions) ([]behavior.Event, error) {
	h := behavior.HashVisitor(scope, visitorToken)
	w.mu.Lock()
	defer w.mu.Unlock()
	out := []behavior.Event{}
	for i := len(w.behavior) - 1; i >= 0; i-- {
		ev := w.behavior[i]
		if ev.Scope == scope && bytes.Equal(ev.VisitorHash, h) {
			out = append(out, ev)
		}
	}
	return out, nil
}

func (w *wireStore) ListSubjectEvents(_ context.Context, scope string, _ behavior.ListOptions) ([]behavior.Event, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := []behavior.Event{}
	for i := len(w.behavior) - 1; i >= 0; i-- {
		ev := w.behavior[i]
		if ev.Scope == scope && ev.Subject != nil {
			out = append(out, ev)
		}
	}
	return out, nil
}

func (w *wireStore) SearchNoResults(_ context.Context, scope string, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	byQuery := map[string]*behavior.NoResultQuery{}
	for _, ev := range w.behavior {
		if ev.Scope != scope || ev.Event != behavior.KindSearchPerformed || ev.ResultCount == nil || *ev.ResultCount != 0 {
			continue
		}
		if !opts.Since.IsZero() && ev.OccurredAt.Before(opts.Since) {
			continue
		}
		if !opts.Until.IsZero() && !ev.OccurredAt.Before(opts.Until) {
			continue
		}
		q, _ := ev.Properties["query"].(string)
		q = strings.ToLower(strings.TrimSpace(q))
		if q == "" {
			continue
		}
		entry, ok := byQuery[q]
		if !ok {
			entry = &behavior.NoResultQuery{Query: q}
			byQuery[q] = entry
		}
		entry.Count++
		if ev.OccurredAt.After(entry.LastSeenAt) {
			entry.LastSeenAt = ev.OccurredAt.UTC()
		}
	}
	out := make([]behavior.NoResultQuery, 0, len(byQuery))
	for _, e := range byQuery {
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Query < out[j].Query
	})
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

func (w *wireStore) ListEventsPage(_ context.Context, scope string, opts behavior.ListEventsOptions) (behavior.EventPage, error) {
	norm, err := behavior.ValidateListEventsOptions(scope, opts)
	if err != nil {
		return behavior.EventPage{Items: []behavior.Event{}}, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	matched := []behavior.Event{}
	for _, ev := range w.behavior {
		if ev.Scope != norm.Scope {
			continue
		}
		if norm.UserID != "" && ev.UserID != norm.UserID {
			continue
		}
		if len(norm.Events) > 0 && !slices.Contains(norm.Events, ev.Event) {
			continue
		}
		if norm.SubjectSystem != "" && (ev.Subject == nil || ev.Subject.System != norm.SubjectSystem) {
			continue
		}
		if norm.SubjectType != "" && (ev.Subject == nil || ev.Subject.Type != norm.SubjectType) {
			continue
		}
		if norm.SubjectID != "" && (ev.Subject == nil || ev.Subject.ID != norm.SubjectID) {
			continue
		}
		if norm.Surface != "" && ev.Surface != norm.Surface {
			continue
		}
		if !norm.Since.IsZero() && ev.OccurredAt.Before(norm.Since) {
			continue
		}
		if !norm.Before.IsZero() && !ev.OccurredAt.Before(norm.Before) {
			continue
		}
		matched = append(matched, ev)
	}
	sort.Slice(matched, func(i, j int) bool {
		if !matched[i].OccurredAt.Equal(matched[j].OccurredAt) {
			return matched[i].OccurredAt.After(matched[j].OccurredAt)
		}
		return matched[i].ID > matched[j].ID
	})
	if norm.Cursor != nil {
		filtered := matched[:0]
		for _, ev := range matched {
			if ev.OccurredAt.Before(norm.Cursor.At) || (ev.OccurredAt.Equal(norm.Cursor.At) && ev.ID < norm.Cursor.ID) {
				filtered = append(filtered, ev)
			}
		}
		matched = filtered
	}
	page := behavior.EventPage{Items: matched}
	if len(page.Items) > norm.Limit {
		page.Items = page.Items[:norm.Limit]
		last := page.Items[norm.Limit-1]
		page.NextCursor = behavior.EncodeEventCursor(norm.Scope, norm.Filter, last.OccurredAt, last.ID)
		page.HasMore = true
	}
	return page, nil
}

func (w *wireStore) SearchAnalytics(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	top, err := w.SearchNoResults(ctx, scope, opts)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	var total, zero, clicks, clickedSearches, posCount int64
	var posSum, rrSum float64
	for _, s := range w.behavior {
		if s.Scope != scope || s.Event != behavior.KindSearchPerformed {
			continue
		}
		if !opts.Since.IsZero() && s.OccurredAt.Before(opts.Since) {
			continue
		}
		if !opts.Until.IsZero() && !s.OccurredAt.Before(opts.Until) {
			continue
		}
		total++
		if s.ResultCount != nil && *s.ResultCount == 0 {
			zero++
		}
		if s.RequestID == "" {
			continue
		}
		hadClick := false
		bestPos := 0
		for _, c := range w.behavior {
			if c.Scope != scope || c.Event == behavior.KindSearchPerformed || c.RequestID != s.RequestID || c.OccurredAt.Before(s.OccurredAt) {
				continue
			}
			hadClick = true
			clicks++
			if c.Position != nil {
				posSum += float64(*c.Position)
				posCount++
				if bestPos == 0 || *c.Position < bestPos {
					bestPos = *c.Position
				}
			}
		}
		if hadClick {
			clickedSearches++
		}
		if bestPos > 0 {
			rrSum += 1.0 / float64(bestPos)
		}
	}
	sum := behavior.SearchAnalyticsSummary{
		Scope:              scope,
		TotalSearches:      total,
		ZeroResultSearches: zero,
		AttributedClicks:   clicks,
		TopQueries:         []behavior.TopSearchQuery{},
		TopNoResultQueries: top,
	}
	if total > 0 {
		sum.ZeroResultRate = float64(zero) / float64(total)
		sum.ClickThroughRate = float64(clickedSearches) / float64(total)
		sum.MRR = rrSum / float64(total)
	}
	if posCount > 0 {
		sum.AverageClickPosition = posSum / float64(posCount)
	}
	return sum, nil
}

func (w *wireStore) EventUsage(_ context.Context, scope string, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	byKind := map[behavior.Kind]int64{}
	bySurface := map[string]int64{}
	subjects := map[string]struct{}{}
	users := map[string]struct{}{}
	anon := map[string]struct{}{}
	var total int64
	for _, ev := range w.behavior {
		if ev.Scope != scope {
			continue
		}
		if !opts.Since.IsZero() && ev.OccurredAt.Before(opts.Since) {
			continue
		}
		if !opts.Until.IsZero() && !ev.OccurredAt.Before(opts.Until) {
			continue
		}
		total++
		byKind[ev.Event]++
		bySurface[ev.Surface]++
		if ev.UserID != "" {
			subjects["u:"+ev.UserID] = struct{}{}
			users[ev.UserID] = struct{}{}
		} else if len(ev.VisitorHash) > 0 {
			k := string(ev.VisitorHash)
			subjects["v:"+k] = struct{}{}
			anon[k] = struct{}{}
		}
	}
	kinds := make([]behavior.EventKindCount, 0, len(byKind))
	for k, c := range byKind {
		kinds = append(kinds, behavior.EventKindCount{Kind: k, Count: c, UniqueSubjects: 1})
	}
	surfaces := make([]behavior.EventSurfaceCount, 0, len(bySurface))
	for sf, c := range bySurface {
		surfaces = append(surfaces, behavior.EventSurfaceCount{Surface: sf, Count: c})
	}
	return behavior.EventUsageSummary{
		Scope:           scope,
		TotalEvents:     total,
		UniqueSubjects:  int64(len(subjects)),
		UniqueUsers:     int64(len(users)),
		UniqueAnonymous: int64(len(anon)),
		ByKind:          kinds,
		BySurface:       surfaces,
		Daily:           []behavior.EventUsageBucket{},
	}, nil
}

type wireCatalog struct{ w *wireStore }

func (c wireCatalog) Upsert(ctx context.Context, scope string, items ...catalog.Item) error {
	return c.w.catalog.Upsert(ctx, scope, items...)
}
func (c wireCatalog) Delete(ctx context.Context, scope string, refs ...catalog.DeleteRef) error {
	return c.w.catalog.Delete(ctx, scope, refs...)
}
func (c wireCatalog) Get(ctx context.Context, scope, system, itemType, id string) (catalog.Item, error) {
	return c.w.catalog.Get(ctx, scope, system, itemType, id)
}
func (c wireCatalog) List(ctx context.Context, scope string, f catalog.ListFilter) (catalog.ItemPage, error) {
	return c.w.catalog.List(ctx, scope, f)
}
func (c wireCatalog) ListByIDs(ctx context.Context, scope string, ids []string, f catalog.ListFilter) ([]catalog.Item, error) {
	return c.w.catalog.ListByIDs(ctx, scope, ids, f)
}
func (c wireCatalog) ListKinds(ctx context.Context, scope, system string) ([]string, error) {
	return c.w.catalog.ListKinds(ctx, scope, system)
}
func (c wireCatalog) Browse(ctx context.Context, scope string, q catalog.BrowseQuery) (catalog.BrowseResult, error) {
	return c.w.catalog.Browse(ctx, scope, q)
}
func (c wireCatalog) CountAndFacets(ctx context.Context, scope string, q catalog.BrowseQuery) (int, map[string][]catalog.FacetCount, error) {
	return c.w.catalog.CountAndFacets(ctx, scope, q)
}
func (c wireCatalog) ListCatalogIDs(ctx context.Context, q catalog.ListCatalogIDsQuery) (catalog.ListCatalogIDsResult, error) {
	return c.w.catalog.ListCatalogIDs(ctx, q)
}

type wireFeedback struct{ w *wireStore }

func (f wireFeedback) Record(_ context.Context, _ string, in feedback.Input) (feedback.Answer, error) {
	in, err := feedback.Validate(in)
	if err != nil {
		return feedback.Answer{}, err
	}
	f.w.mu.Lock()
	defer f.w.mu.Unlock()
	ans := feedback.Answer{
		ID:         uuid.NewString(),
		CustomerID: in.CustomerID,
		Prompt:     in.Prompt,
		Subject:    in.Subject,
		Text:       in.Text,
		Producer:   in.Producer,
		CreatedAt:  time.Now().UTC(),
	}
	f.w.feedback = append(f.w.feedback, ans)
	return ans, nil
}

func (f wireFeedback) List(_ context.Context, _ string, opts feedback.ListOptions) (feedback.Page, error) {
	f.w.mu.Lock()
	defer f.w.mu.Unlock()
	out := []feedback.Answer{}
	for _, a := range f.w.feedback {
		if opts.Prompt != "" && a.Prompt != opts.Prompt {
			continue
		}
		out = append(out, a)
	}
	return feedback.Page{Answers: out}, nil
}

type wireJourney struct{ w *wireStore }

func (j wireJourney) EvaluateFunnel(_ context.Context, p journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	norm, err := journey.ValidateEvaluateFunnelParams(p)
	if err != nil {
		return journey.EvaluatedFunnel{}, err
	}
	return journey.EvaluatedFunnel{
		Steps: journey.ComputeEvaluatedSteps(norm.Steps, []int64{5, 2}),
	}, nil
}

type wirePolls struct{ w *wireStore }

func (p wirePolls) CreateQuestion(_ context.Context, in polls.CreateQuestionInput) (polls.Question, error) {
	in, err := polls.ValidateCreateQuestion(in)
	if err != nil {
		return polls.Question{}, err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	qid := uuid.NewString()
	opts := make([]polls.Option, len(in.Options))
	for i, o := range in.Options {
		opts[i] = polls.Option{ID: uuid.NewString(), QuestionID: qid, Label: o.Label, Position: i}
	}
	now := time.Now().UTC()
	q := polls.Question{
		ID: qid, Scope: in.Scope, Question: in.Question, Language: in.Language,
		MaxChoices: in.MaxChoices, IsActive: *in.IsActive, LiveAt: now,
		Options: opts, ViewerChoices: []string{}, CreatedAt: now, UpdatedAt: now,
	}
	p.w.questions[qid] = q
	return q, nil
}

func (p wirePolls) CloseQuestion(_ context.Context, scope, qid string) (polls.Question, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	q, ok := p.w.questions[qid]
	if !ok || q.Scope != scope {
		return polls.Question{}, polls.ErrNotFound
	}
	now := time.Now().UTC()
	q.IsActive = false
	q.ClosesAt = &now
	p.w.questions[qid] = q
	return q, nil
}

func (p wirePolls) ListQuestions(_ context.Context, opts polls.ListQuestionsOptions) (polls.QuestionPage, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	out := []polls.Question{}
	for _, q := range p.w.questions {
		if q.Scope == opts.Scope {
			out = append(out, q)
		}
	}
	return polls.QuestionPage{Items: out}, nil
}

func (p wirePolls) GetQuestion(_ context.Context, scope, qid string, _ polls.ViewerRef) (polls.Question, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	q, ok := p.w.questions[qid]
	if !ok || q.Scope != scope {
		return polls.Question{}, polls.ErrNotFound
	}
	return q, nil
}

func (p wirePolls) Vote(_ context.Context, in polls.VoteInput) (polls.Question, error) {
	v, err := polls.ValidateVote(in)
	if err != nil {
		return polls.Question{}, err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	q := p.w.questions[v.QuestionID]
	q.TotalVoters++
	for i := range q.Options {
		if slices.Contains(v.OptionIDs, q.Options[i].ID) {
			q.Options[i].VoteCount++
			q.TotalVotes++
			q.Options[i].VoterShare = polls.ComputeVoterShare(q.Options[i].VoteCount, q.TotalVoters)
		}
	}
	q.ViewerChoices = append([]string(nil), v.OptionIDs...)
	p.w.questions[q.ID] = q
	return q, nil
}

func TestClientEndToEndWithServer(t *testing.T) {
	store := newWireStore()
	pl := wirePolls{w: store}
	srv, err := server.New(server.Config{
		Keys: []server.APIKey{
			{Scope: scopeMain, Secret: svcSecret, Role: server.RoleService, Name: "wire-service"},
		},
		Profiles:      store,
		Behavior:      store,
		Catalog:       wireCatalog{w: store},
		Feedback:      wireFeedback{w: store},
		JourneyFunnel: wireJourney{w: store},
		Polls:         pl,
		PollsAdmin:    pl,
	})
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := client.New(client.Config{
		BaseURL:       ts.URL,
		APIKey:        svcSecret,
		ExpectedScope: scopeMain,
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	ctx := context.Background()

	// Ready probe.
	if err := c.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	// Profiles upsert + get.
	prof, err := c.UpsertProfile(ctx, client.ProfileUpsert{
		UserID:  aliceID,
		Traits:  map[string]any{"plan": "pro"},
		Billing: &profiles.Billing{Status: "active", PlanKey: "pro", Active: true},
		Consent: &profiles.Consent{EmailMarketing: true, ProactiveOutreach: true},
	})
	if err != nil {
		t.Fatalf("UpsertProfile: %v", err)
	}
	if prof.UserID != aliceID || prof.Traits["plan"] != "pro" || !prof.Billing.Active {
		t.Fatalf("unexpected profile: %+v", prof)
	}
	gotProf, err := c.GetProfile(ctx, aliceID)
	if err != nil || gotProf.UserID != aliceID {
		t.Fatalf("GetProfile: %+v, err=%v", gotProf, err)
	}

	// Events single + identify + batch + list + summary.
	visTok := "wire_visitor_token_1234567890"
	recorded, err := c.RecordEvent(ctx, behavior.EventInput{
		Event:       behavior.KindContentViewed,
		AnonymousID: visTok,
		Subject:     &behavior.Subject{System: "contentkit", Type: "post", ID: "post_1"},
	})
	if err != nil || recorded.ID == "" {
		t.Fatalf("RecordEvent single: %+v, err=%v", recorded, err)
	}
	backfilled, err := c.Identify(ctx, visTok, aliceID)
	if err != nil || backfilled != 1 {
		t.Fatalf("Identify: backfilled=%d err=%v", backfilled, err)
	}
	batch, err := c.RecordEvents(ctx,
		behavior.EventInput{Event: behavior.KindContentCompleted, UserID: aliceID, Subject: &behavior.Subject{System: "contentkit", Type: "post", ID: "post_1"}},
		behavior.EventInput{Event: behavior.KindSearchPerformed, UserID: aliceID, RequestID: "req_wire_1", ResultCount: behavior.Int(0), Properties: map[string]any{"query": "missing term"}},
	)
	if err != nil || batch.Accepted != 2 || len(batch.Rejected) != 0 || len(batch.Events) != 2 {
		t.Fatalf("RecordEvents batch: %+v, err=%v", batch, err)
	}
	page, err := c.ListEvents(ctx, behavior.ListEventsOptions{UserID: aliceID, Limit: 10})
	if err != nil || len(page.Items) != 3 || page.HasMore {
		t.Fatalf("ListEvents: %+v, err=%v", page, err)
	}
	summary, err := c.ProfileSummary(ctx, aliceID, client.ProfileSummaryOptions{SubjectSystem: "contentkit"})
	if err != nil || summary.TotalEvents != 3 {
		t.Fatalf("ProfileSummary: %+v, err=%v", summary, err)
	}
	noRes, err := c.SearchNoResults(ctx, behavior.SearchAnalyticsOptions{Limit: 10})
	if err != nil || len(noRes) != 1 || noRes[0].Query != "missing term" || noRes[0].Count != 1 {
		t.Fatalf("SearchNoResults: %+v, err=%v", noRes, err)
	}
	searchStats, err := c.SearchAnalytics(ctx, behavior.SearchAnalyticsOptions{Limit: 10})
	if err != nil || searchStats.TotalSearches != 1 || searchStats.ZeroResultSearches != 1 || len(searchStats.TopNoResultQueries) != 1 {
		t.Fatalf("SearchAnalytics: %+v, err=%v", searchStats, err)
	}
	eventUsage, err := c.EventUsage(ctx, behavior.EventUsageOptions{Limit: 10})
	if err != nil || eventUsage.TotalEvents == 0 || eventUsage.UniqueSubjects == 0 {
		t.Fatalf("EventUsage: %+v, err=%v", eventUsage, err)
	}

	// Catalog upsert / delete + Rankings / Recommend / Search.
	if upRes, err := c.UpsertCatalogItems(ctx,
		catalog.Item{System: "contentkit", Type: "post", ID: "post_1", Title: "Go Patterns", Tags: []string{"golang"}, Creators: []string{"alice-author"}, Active: true},
		catalog.Item{System: "contentkit", Type: "post", ID: "post_2", Title: "Go Concurrency", Tags: []string{"golang"}, Creators: []string{"alice-author"}, Active: true},
		catalog.Item{System: "contentkit", Type: "post", ID: "post_3", Title: "Temporary Post", Tags: []string{"temp"}, Active: true},
	); err != nil || upRes.Accepted != 3 || len(upRes.Rejected) != 0 {
		t.Fatalf("UpsertCatalogItems: %+v, err=%v", upRes, err)
	}
	if delRes, err := c.DeleteCatalogItems(ctx, catalog.DeleteRef{System: "contentkit", Type: "post", ID: "post_3"}); err != nil || delRes.Accepted != 1 || len(delRes.Rejected) != 0 {
		t.Fatalf("DeleteCatalogItems: %+v, err=%v", delRes, err)
	}
	idPage1, err := c.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{System: "contentkit", ItemType: "post", Limit: 1})
	if err != nil || !slices.Equal(idPage1.IDs, []string{"post_1"}) || !idPage1.HasMore || idPage1.NextAfterID != "post_1" {
		t.Fatalf("ListCatalogIDs page 1: %+v, err=%v", idPage1, err)
	}
	idPage2, err := c.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{System: "contentkit", ItemType: "post", AfterID: idPage1.NextAfterID, Limit: 1})
	if err != nil || !slices.Equal(idPage2.IDs, []string{"post_2"}) || idPage2.HasMore || idPage2.NextAfterID != "" {
		t.Fatalf("ListCatalogIDs page 2: %+v, err=%v", idPage2, err)
	}
	rankings, err := c.Rankings(ctx, recommend.RankingsQuery{System: "contentkit", Type: "post", Limit: 10})
	if err != nil || len(rankings.Items) != 2 || rankings.Items[0].ID != "post_1" {
		t.Fatalf("Rankings: %+v, err=%v", rankings, err)
	}
	recs, err := c.Recommend(ctx, recommend.RecommendQuery{UserID: aliceID, System: "contentkit", Type: "post", ExcludeSeen: true, Limit: 10})
	if err != nil || len(recs.Items) != 1 || recs.Items[0].ID != "post_2" {
		t.Fatalf("Recommend: %+v, err=%v", recs, err)
	}
	srch, err := c.Search(ctx, recommend.SearchQuery{Query: "concurrency", UserID: aliceID, Limit: 10})
	if err != nil || len(srch.Items) != 1 || srch.Items[0].ID != "post_2" {
		t.Fatalf("Search: %+v, err=%v", srch, err)
	}

	// Feedback record + list.
	ans, err := c.RecordFeedback(ctx, feedback.Input{
		CustomerID: aliceID,
		Prompt:     "cancellation",
		Text:       "Will come back next quarter",
	})
	if err != nil || ans.Text != "Will come back next quarter" {
		t.Fatalf("RecordFeedback: %+v, err=%v", ans, err)
	}
	fbPage, err := c.ListFeedback(ctx, feedback.ListOptions{Prompt: "cancellation"})
	if err != nil || len(fbPage.Answers) != 1 {
		t.Fatalf("ListFeedback: %+v, err=%v", fbPage, err)
	}

	// Unified funnel event + evaluate funnel.
	if _, err := c.RecordEvent(ctx, behavior.EventInput{
		Event:       behavior.KindPageViewed,
		AnonymousID: visTok,
		Path:        "/pricing",
	}); err != nil {
		t.Fatalf("RecordEvent funnel event: %v", err)
	}
	funnel, err := c.EvaluateFunnel(ctx, journey.EvaluateFunnelParams{
		Steps: []journey.FunnelStepDef{
			{Name: "Pricing", Event: journey.KindPageViewed},
			{Name: "CTA", Event: journey.KindCTAClicked},
		},
	})
	if err != nil || len(funnel.Steps) != 2 {
		t.Fatalf("EvaluateFunnel: %+v, err=%v", funnel, err)
	}

	// Polls create + list + get + vote + close.
	q, err := c.CreatePoll(ctx, polls.CreateQuestionInput{
		Question: "Next feature?",
		Options:  []polls.OptionInput{{Label: "Dark mode"}, {Label: "Mobile app"}},
	})
	if err != nil || len(q.Options) != 2 {
		t.Fatalf("CreatePoll: %+v, err=%v", q, err)
	}
	listed, err := c.ListPolls(ctx, polls.ViewerRef{UserID: aliceID})
	if err != nil || len(listed.Items) != 1 || listed.HasMore {
		t.Fatalf("ListPolls: %+v, err=%v", listed, err)
	}
	loaded, err := c.GetPoll(ctx, q.ID, polls.ViewerRef{UserID: aliceID})
	if err != nil || loaded.ID != q.ID {
		t.Fatalf("GetPoll: %+v, err=%v", loaded, err)
	}
	voted, err := c.VotePoll(ctx, q.ID, []string{q.Options[0].ID}, polls.ViewerRef{UserID: aliceID})
	if err != nil || voted.TotalVoters != 1 {
		t.Fatalf("VotePoll: %+v, err=%v", voted, err)
	}
	closed, err := c.ClosePoll(ctx, q.ID)
	if err != nil || closed.IsActive {
		t.Fatalf("ClosePoll: %+v, err=%v", closed, err)
	}

	// EraseUser.
	if err := c.EraseUser(ctx, aliceID, client.WithEraseEmail("alice@example.com")); err != nil {
		t.Fatalf("EraseUser: %v", err)
	}

	// Scope mismatch rejected by server (403 scope_mismatch -> ErrScopeMismatch).
	wrongScopeClient, err := client.New(client.Config{
		BaseURL:       ts.URL,
		APIKey:        svcSecret,
		ExpectedScope: "other-scope",
	})
	if err != nil {
		t.Fatalf("client.New wrongScope: %v", err)
	}
	_, err = wrongScopeClient.GetProfile(ctx, aliceID)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusForbidden || apiErr.Code != "scope_mismatch" || !errors.Is(err, client.ErrScopeMismatch) {
		t.Fatalf("expected 403 scope_mismatch APIError, got %v", err)
	}
}

func TestClientRejectsMismatchedBoundScopeAndRedirects(t *testing.T) {
	// Server returns 200 OK but with a different X-UI-Bound-Scope header.
	badScopeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(client.HeaderBoundScope, "wrong-tenant")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"scope":"wrong-tenant","user_id":"` + aliceID + `"}`))
	}))
	defer badScopeSrv.Close()

	c, err := client.New(client.Config{
		BaseURL:       badScopeSrv.URL,
		APIKey:        svcSecret,
		ExpectedScope: scopeMain,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetProfile(context.Background(), aliceID)
	var scopeErr *client.ScopeMismatchError
	if !errors.As(err, &scopeErr) || !errors.Is(err, client.ErrScopeMismatch) || scopeErr.Actual != "wrong-tenant" {
		t.Fatalf("expected ScopeMismatchError, got %v", err)
	}

	// Redirects must never be followed.
	followed := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		followed = true
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redir.Close()

	rc, err := client.New(client.Config{BaseURL: redir.URL, APIKey: svcSecret})
	if err != nil {
		t.Fatal(err)
	}
	_, err = rc.GetProfile(context.Background(), aliceID)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusFound {
		t.Fatalf("expected 302 APIError, got %v", err)
	}
	if followed {
		t.Fatal("client followed HTTP redirect")
	}
}
