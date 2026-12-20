package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
	"github.com/open-rails/user-intelligence/webhook"
)

const (
	testUserAlice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	testScopeA    = "site-alpha"
	testScopeB    = "site-beta"
	testSvcKey    = "ui_svc_alpha_secret_123"
	testIngestKey = "ui_ing_alpha_secret_456"
	testAdminKey  = "ui_adm_alpha_secret_789"
	testBetaKey   = "ui_svc_beta_secret_000"
)

// --- In-memory mock stores ---

type memProfileStore struct {
	mu      sync.Mutex
	items   map[string]profiles.Profile
	erased  map[string]bool
	calls   int
	nowFunc func() time.Time
}

func newMemProfileStore() *memProfileStore {
	return &memProfileStore{
		items:   map[string]profiles.Profile{},
		erased:  map[string]bool{},
		nowFunc: time.Now,
	}
}

func (m *memProfileStore) key(scope, userID string) string { return scope + ":" + userID }

func (m *memProfileStore) Get(_ context.Context, scope, userID string) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	p, ok := m.items[m.key(scope, userID)]
	if !ok {
		return profiles.Profile{}, profiles.ErrNotFound
	}
	return p, nil
}

func (m *memProfileStore) UpsertTraits(_ context.Context, scope, userID string, traits map[string]any) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	k := m.key(scope, userID)
	if m.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	clean, err := profiles.ValidateTraits(traits)
	if err != nil {
		return profiles.Profile{}, err
	}
	now := m.nowFunc().UTC()
	p, ok := m.items[k]
	if !ok {
		p = profiles.Profile{Scope: scope, UserID: userID, CreatedAt: now}
	}
	if p.Traits == nil && len(clean) > 0 {
		p.Traits = map[string]any{}
	}
	for tk, tv := range clean {
		if tv == nil {
			delete(p.Traits, tk)
		} else {
			p.Traits[tk] = tv
		}
	}
	p.UpdatedAt = now
	m.items[k] = p
	return p, nil
}

func (m *memProfileStore) UpdateBilling(_ context.Context, scope, userID string, b profiles.Billing) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	k := m.key(scope, userID)
	if m.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	vb, err := profiles.ValidateBilling(b)
	if err != nil {
		return profiles.Profile{}, err
	}
	now := m.nowFunc().UTC()
	p, ok := m.items[k]
	if !ok {
		p = profiles.Profile{Scope: scope, UserID: userID, CreatedAt: now}
	}
	p.Billing = vb
	p.UpdatedAt = now
	m.items[k] = p
	return p, nil
}

func (m *memProfileStore) SetConsent(_ context.Context, scope, userID string, c profiles.Consent) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	k := m.key(scope, userID)
	if m.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	vc, err := profiles.ValidateConsent(c)
	if err != nil {
		return profiles.Profile{}, err
	}
	now := m.nowFunc().UTC()
	p, ok := m.items[k]
	if !ok {
		p = profiles.Profile{Scope: scope, UserID: userID, CreatedAt: now}
	}
	p.Consent = vc
	p.UpdatedAt = now
	m.items[k] = p
	return p, nil
}

func (m *memProfileStore) Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error) {
	var (
		p   profiles.Profile
		err error
	)
	if in.Traits != nil || (in.Billing == nil && in.Consent == nil && in.Timezone == nil) {
		p, err = m.UpsertTraits(ctx, scope, userID, in.Traits)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Billing != nil {
		p, err = m.UpdateBilling(ctx, scope, userID, *in.Billing)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Consent != nil {
		p, err = m.SetConsent(ctx, scope, userID, *in.Consent)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Timezone != nil {
		p, err = m.SetTimezone(ctx, scope, userID, *in.Timezone)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	return p, nil
}

func (m *memProfileStore) EraseUser(_ context.Context, scope, userID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := m.key(scope, userID)
	now := m.nowFunc().UTC()
	m.erased[k] = true
	p := m.items[k]
	p.Scope = scope
	p.UserID = userID
	p.Traits = nil
	p.Billing = profiles.Billing{}
	p.Consent = profiles.Consent{}
	p.ErasedAt = &now
	p.UpdatedAt = now
	m.items[k] = p
	return nil
}

type memBehaviorStore struct {
	mu     sync.Mutex
	events []behavior.Event
	links  map[string]string // scope:hexhash -> userID
	erased []string
}

func newMemBehaviorStore() *memBehaviorStore {
	return &memBehaviorStore{links: map[string]string{}}
}

func (m *memBehaviorStore) Record(_ context.Context, in behavior.EventInput) (behavior.Event, error) {
	ev, err := behavior.Validate(in)
	if err != nil {
		return behavior.Event{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ev.ID = uuid.NewString()
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	if !in.SkipVisitorLinkResolve && ev.UserID == "" && len(ev.VisitorHash) > 0 {
		if uid, ok := m.links[ev.Scope+":"+hex.EncodeToString(ev.VisitorHash)]; ok {
			ev.UserID = uid
		}
	}
	m.events = append(m.events, ev)
	return ev, nil
}

func (m *memBehaviorStore) RecordBatch(ctx context.Context, inputs []behavior.EventInput) ([]behavior.Event, error) {
	out := make([]behavior.Event, 0, len(inputs))
	for _, in := range inputs {
		ev, err := m.Record(ctx, in)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

func (m *memBehaviorStore) Identify(_ context.Context, scope, userID, visitorToken string) (int64, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return 0, err
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return 0, err
	}
	tok, err := behavior.ValidateVisitorToken(visitorToken)
	if err != nil {
		return 0, err
	}
	h := behavior.HashVisitor(scope, tok)
	hexH := hex.EncodeToString(h)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.links[scope+":"+hexH] = uid
	var n int64
	for i := range m.events {
		if m.events[i].Scope == scope && m.events[i].UserID == "" && bytes.Equal(m.events[i].VisitorHash, h) {
			m.events[i].UserID = uid
			n++
		}
	}
	return n, nil
}

func (m *memBehaviorStore) ListByUser(_ context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]behavior.Event, 0)
	for i := len(m.events) - 1; i >= 0; i-- {
		ev := m.events[i]
		if ev.Scope != scope || ev.UserID != userID {
			continue
		}
		if len(opts.Kinds) > 0 && !slices.Contains(opts.Kinds, ev.Event) {
			continue
		}
		if opts.SubjectSystem != "" && (ev.Subject == nil || ev.Subject.System != opts.SubjectSystem) {
			continue
		}
		if !opts.Before.IsZero() && !ev.OccurredAt.Before(opts.Before) {
			continue
		}
		out = append(out, ev)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			break
		}
	}
	return out, nil
}

func (m *memBehaviorStore) ListEventsPage(_ context.Context, scope string, opts behavior.ListEventsOptions) (behavior.EventPage, error) {
	norm, err := behavior.ValidateListEventsOptions(scope, opts)
	if err != nil {
		return behavior.EventPage{Items: []behavior.Event{}}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	matched := []behavior.Event{}
	for _, ev := range m.events {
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

func (m *memBehaviorStore) RecentSubjects(_ context.Context, scope, userID, system string, kinds []behavior.Kind, limit int) ([]behavior.RecentSubject, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bySubj := map[behavior.Subject]*behavior.RecentSubject{}
	for _, ev := range m.events {
		if ev.Scope != scope || ev.UserID != userID || ev.Subject == nil {
			continue
		}
		if system != "" && ev.Subject.System != system {
			continue
		}
		if len(kinds) > 0 && !slices.Contains(kinds, ev.Event) {
			continue
		}
		rs, ok := bySubj[*ev.Subject]
		if !ok {
			rs = &behavior.RecentSubject{Subject: *ev.Subject}
			bySubj[*ev.Subject] = rs
		}
		rs.EventCount++
		if ev.OccurredAt.After(rs.LastOccurredAt) {
			rs.LastOccurredAt = ev.OccurredAt
			rs.LastEvent = ev.Event
			rs.LastValue = ev.Value
		}
	}
	out := make([]behavior.RecentSubject, 0, len(bySubj))
	for _, rs := range bySubj {
		out = append(out, *rs)
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *memBehaviorStore) SearchNoResults(_ context.Context, scope string, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byQuery := map[string]*behavior.NoResultQuery{}
	for _, ev := range m.events {
		if ev.Scope != scope || ev.Event != behavior.KindSearchPerformed || ev.ResultCount == nil || *ev.ResultCount != 0 {
			continue
		}
		q, _ := ev.Properties["query"].(string)
		q = strings.ToLower(strings.TrimSpace(q))
		if q == "" {
			continue
		}
		e, ok := byQuery[q]
		if !ok {
			e = &behavior.NoResultQuery{Query: q}
			byQuery[q] = e
		}
		e.Count++
		if ev.OccurredAt.After(e.LastSeenAt) {
			e.LastSeenAt = ev.OccurredAt.UTC()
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

func (m *memBehaviorStore) SearchAnalytics(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	top, err := m.SearchNoResults(ctx, scope, opts)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var total, zero int64
	for _, ev := range m.events {
		if ev.Scope != scope || ev.Event != behavior.KindSearchPerformed {
			continue
		}
		total++
		if ev.ResultCount != nil && *ev.ResultCount == 0 {
			zero++
		}
	}
	var zeroRate float64
	if total > 0 {
		zeroRate = float64(zero) / float64(total)
	}
	return behavior.SearchAnalyticsSummary{
		Scope:              scope,
		TotalSearches:      total,
		ZeroResultSearches: zero,
		ZeroResultRate:     zeroRate,
		TopQueries:         []behavior.TopSearchQuery{},
		TopNoResultQueries: top,
	}, nil
}

func (m *memBehaviorStore) EventUsage(_ context.Context, scope string, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byKind := map[behavior.Kind]int64{}
	bySurface := map[string]int64{}
	subjects := map[string]struct{}{}
	users := map[string]struct{}{}
	anon := map[string]struct{}{}
	var total int64
	for _, ev := range m.events {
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

func (m *memBehaviorStore) EraseUser(_ context.Context, scope, userID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.erased = append(m.erased, scope+":"+userID)
	kept := m.events[:0]
	for _, ev := range m.events {
		if ev.Scope == scope && ev.UserID == userID {
			continue
		}
		kept = append(kept, ev)
	}
	m.events = kept
	return nil
}

type memFeedbackStore struct {
	mu      sync.Mutex
	answers []feedback.Answer
	scopes  []string
	erased  []string
}

func (m *memFeedbackStore) Record(_ context.Context, scope string, in feedback.Input) (feedback.Answer, error) {
	in, err := feedback.Validate(in)
	if err != nil {
		return feedback.Answer{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	id := in.ID
	if id == "" {
		id = uuid.NewString()
	}
	created := in.CreatedAt
	if created.IsZero() {
		created = time.Now().UTC()
	}
	ans := feedback.Answer{
		ID:         id,
		CustomerID: in.CustomerID,
		Prompt:     in.Prompt,
		Subject:    in.Subject,
		Text:       in.Text,
		Producer:   in.Producer,
		CreatedAt:  created,
	}
	m.answers = append(m.answers, ans)
	m.scopes = append(m.scopes, scope)
	return ans, nil
}

func (m *memFeedbackStore) List(_ context.Context, scope string, opts feedback.ListOptions) (feedback.Page, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []feedback.Answer{}
	for i := len(m.answers) - 1; i >= 0; i-- {
		if m.scopes[i] != scope {
			continue
		}
		a := m.answers[i]
		if opts.Prompt != "" && a.Prompt != opts.Prompt {
			continue
		}
		if opts.CustomerID != "" && a.CustomerID != opts.CustomerID {
			continue
		}
		if opts.Subject != nil && (a.Subject == nil || *a.Subject != *opts.Subject) {
			continue
		}
		out = append(out, a)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			break
		}
	}
	return feedback.Page{Answers: out}, nil
}

func (m *memFeedbackStore) EraseUser(_ context.Context, scope, userID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.erased = append(m.erased, scope+":"+userID)
	now := time.Now().UTC()
	for i := range m.answers {
		if m.scopes[i] == scope && m.answers[i].CustomerID == userID {
			m.answers[i].Text = ""
			m.answers[i].Subject = nil
			m.answers[i].ErasedAt = &now
		}
	}
	return nil
}

type memJourneyStore struct {
	mu     sync.Mutex
	erased []string
}

func (m *memJourneyStore) EvaluateFunnel(_ context.Context, p journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	norm, err := journey.ValidateEvaluateFunnelParams(p)
	if err != nil {
		return journey.EvaluatedFunnel{}, err
	}
	counts := make([]int64, len(norm.Steps))
	for i := range counts {
		counts[i] = int64(10 - i*3)
	}
	return journey.EvaluatedFunnel{
		Slug:          norm.Slug,
		WindowSeconds: norm.WindowSeconds,
		Steps:         journey.ComputeEvaluatedSteps(norm.Steps, counts),
	}, nil
}

func (m *memJourneyStore) EraseUser(_ context.Context, scope, userID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.erased = append(m.erased, scope+":"+userID)
	return nil
}

type memPollsStore struct {
	mu        sync.Mutex
	questions map[string]polls.Question
	votes     map[string]map[string][]string // qid -> actor -> optionIDs
	erased    []string
}

func newMemPollsStore() *memPollsStore {
	return &memPollsStore{
		questions: map[string]polls.Question{},
		votes:     map[string]map[string][]string{},
	}
}

func (m *memPollsStore) CreateQuestion(_ context.Context, in polls.CreateQuestionInput) (polls.Question, error) {
	in, err := polls.ValidateCreateQuestion(in)
	if err != nil {
		return polls.Question{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	qid := in.ID
	if qid == "" {
		qid = uuid.NewString()
	}
	now := time.Now().UTC()
	liveAt := in.LiveAt
	if liveAt.IsZero() {
		liveAt = now
	}
	opts := make([]polls.Option, len(in.Options))
	for i, o := range in.Options {
		oid := o.ID
		if oid == "" {
			oid = uuid.NewString()
		}
		opts[i] = polls.Option{ID: oid, QuestionID: qid, Label: o.Label, ImageKey: o.ImageKey, Position: i}
	}
	q := polls.Question{
		ID:              qid,
		Scope:           in.Scope,
		Question:        in.Question,
		Language:        in.Language,
		MaxChoices:      in.MaxChoices,
		AllowVoteChange: in.AllowVoteChange,
		IsActive:        *in.IsActive,
		LiveAt:          liveAt,
		ClosesAt:        in.ClosesAt,
		Subject:         in.Subject,
		Options:         opts,
		ViewerChoices:   []string{},
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	m.questions[qid] = q
	return q, nil
}

func (m *memPollsStore) CloseQuestion(_ context.Context, scope, questionID string) (polls.Question, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.questions[questionID]
	if !ok || q.Scope != scope {
		return polls.Question{}, polls.ErrNotFound
	}
	now := time.Now().UTC()
	q.IsActive = false
	q.ClosesAt = &now
	m.questions[questionID] = q
	return q, nil
}

func (m *memPollsStore) ListQuestions(_ context.Context, opts polls.ListQuestionsOptions) (polls.QuestionPage, error) {
	scope, err := polls.ValidateScope(opts.Scope)
	if err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, err
	}
	lang, err := polls.ValidateLanguage(opts.Language)
	if err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, err
	}
	subj, err := polls.ValidateSubject(opts.Subject)
	if err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, err
	}
	limit := opts.Limit
	if limit == 0 {
		limit = polls.DefaultListLimit
	}
	fp := polls.QuestionFilterFingerprint(lang, subj, opts.IncludeClosed, opts.IncludeInactive)
	var cur *polls.QuestionCursor
	if opts.Cursor != "" {
		c, cerr := polls.DecodeQuestionCursor(opts.Cursor, scope, fp)
		if cerr != nil {
			return polls.QuestionPage{Items: []polls.Question{}}, cerr
		}
		cur = &c
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	out := []polls.Question{}
	for _, q := range m.questions {
		if q.Scope != scope {
			continue
		}
		if !opts.IncludeInactive && !q.IsActive {
			continue
		}
		if !opts.IncludeClosed && q.ClosesAt != nil {
			continue
		}
		if lang != "" && q.Language != lang {
			continue
		}
		if subj != nil && (q.Subject == nil || *q.Subject != *subj) {
			continue
		}
		out = append(out, m.withViewerChoices(q, opts.Viewer))
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LiveAt.Equal(out[j].LiveAt) {
			return out[i].LiveAt.After(out[j].LiveAt)
		}
		return out[i].ID > out[j].ID
	})
	if cur != nil {
		filtered := out[:0]
		for _, q := range out {
			if q.LiveAt.Before(cur.LiveAt) || (q.LiveAt.Equal(cur.LiveAt) && q.ID < cur.ID) {
				filtered = append(filtered, q)
			}
		}
		out = filtered
	}
	page := polls.QuestionPage{Items: out}
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		last := page.Items[limit-1]
		page.NextCursor = polls.EncodeQuestionCursor(scope, fp, last.LiveAt, last.ID)
		page.HasMore = true
	}
	return page, nil
}

func (m *memPollsStore) GetQuestion(_ context.Context, scope, questionID string, viewer polls.ViewerRef) (polls.Question, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.questions[questionID]
	if !ok || q.Scope != scope {
		return polls.Question{}, polls.ErrNotFound
	}
	return m.withViewerChoices(q, viewer), nil
}

func (m *memPollsStore) Vote(_ context.Context, in polls.VoteInput) (polls.Question, error) {
	v, err := polls.ValidateVote(in)
	if err != nil {
		return polls.Question{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.questions[v.QuestionID]
	if !ok || q.Scope != v.Scope {
		return polls.Question{}, polls.ErrNotFound
	}
	actor := "u:" + v.UserID
	if v.UserID == "" {
		actor = "v:" + hex.EncodeToString(v.VisitorHash)
	}
	if m.votes[q.ID] == nil {
		m.votes[q.ID] = map[string][]string{}
	}
	if _, existed := m.votes[q.ID][actor]; !existed {
		q.TotalVoters++
	}
	m.votes[q.ID][actor] = v.OptionIDs
	for i := range q.Options {
		if slices.Contains(v.OptionIDs, q.Options[i].ID) {
			q.Options[i].VoteCount++
			q.TotalVotes++
			q.Options[i].VoterShare = polls.ComputeVoterShare(q.Options[i].VoteCount, q.TotalVoters)
		}
	}
	m.questions[q.ID] = q
	q.ViewerChoices = append([]string(nil), v.OptionIDs...)
	return q, nil
}

func (m *memPollsStore) withViewerChoices(q polls.Question, viewer polls.ViewerRef) polls.Question {
	var actor string
	if viewer.UserID != "" {
		actor = "u:" + viewer.UserID
	} else if viewer.AnonymousID != "" {
		actor = "v:" + hex.EncodeToString(polls.HashVisitor(q.Scope, viewer.AnonymousID))
	}
	if actor != "" {
		if ch, ok := m.votes[q.ID][actor]; ok {
			q.ViewerChoices = append([]string(nil), ch...)
		}
	}
	return q
}

func (m *memPollsStore) EraseUser(_ context.Context, scope, userID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.erased = append(m.erased, scope+":"+userID)
	return nil
}

// --- Test Harness ---

type testEnv struct {
	srv      *httptest.Server
	profiles *memProfileStore
	behavior *memBehaviorStore
	catalog  *memCatalogStore
	feedback *memFeedbackStore
	journey  *memJourneyStore
	polls    *memPollsStore
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	prof := newMemProfileStore()
	beh := newMemBehaviorStore()
	cat := newMemCatalogStore()
	fb := &memFeedbackStore{}
	jrn := &memJourneyStore{}
	pl := newMemPollsStore()

	adminDigest := sha256.Sum256([]byte(testAdminKey))
	s, err := New(Config{
		Keys: []APIKey{
			{Scope: testScopeA, Secret: testSvcKey, Role: RoleService, Name: "alpha-service"},
			{Scope: testScopeA, Secret: testIngestKey, Role: RoleIngest, Name: "alpha-ingest"},
			{Scope: testScopeA, SecretHash: hex.EncodeToString(adminDigest[:]), Role: RoleAdmin, Name: "alpha-admin"},
			{Scope: testScopeB, Secret: testBetaKey, Role: RoleService, Name: "beta-service"},
		},
		Profiles:      prof,
		Behavior:      beh,
		Catalog:       cat,
		Feedback:      fb,
		JourneyFunnel: jrn,
		Polls:         pl,
		PollsAdmin:    pl,
	})
	if err != nil {
		t.Fatalf("New server: %v", err)
	}
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	return &testEnv{
		srv:      ts,
		profiles: prof,
		behavior: beh,
		catalog:  cat,
		feedback: fb,
		journey:  jrn,
		polls:    pl,
	}
}

func doReq(t *testing.T, method, url, token string, headers map[string]string, body any) *http.Response {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(b)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	return resp
}

func decodeErrorCode(t *testing.T, resp *http.Response) string {
	t.Helper()
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	return env.Error.Code
}

func TestHealthAuthRolesAndScopeBinding(t *testing.T) {
	env := newTestEnv(t)

	// Unauthenticated /livez and /readyz return 200.
	for _, path := range []string{"/livez", "/readyz"} {
		resp := doReq(t, http.MethodGet, env.srv.URL+path, "", nil, nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, resp.StatusCode)
		}
	}

	// Missing API key -> 401.
	resp := doReq(t, http.MethodGet, env.srv.URL+"/v1/profiles/"+testUserAlice, "", nil, nil)
	code := decodeErrorCode(t, resp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || code != CodeUnauthenticated {
		t.Fatalf("missing key: status=%d code=%q", resp.StatusCode, code)
	}

	// Invalid API key -> 401.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/profiles/"+testUserAlice, "wrong-key", nil, nil)
	code = decodeErrorCode(t, resp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || code != CodeUnauthenticated {
		t.Fatalf("bad key: status=%d code=%q", resp.StatusCode, code)
	}

	// Wrong role (ingest key calling profiles) -> 403 forbidden.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/profiles/"+testUserAlice, testIngestKey, nil, nil)
	code = decodeErrorCode(t, resp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || code != CodeForbidden {
		t.Fatalf("wrong role: status=%d code=%q", resp.StatusCode, code)
	}
	if got := resp.Header.Get(HeaderBoundScope); got != testScopeA {
		t.Fatalf("X-UI-Bound-Scope = %q, want %q", got, testScopeA)
	}

	// X-UI-Expected-Scope mismatch -> 403 scope_mismatch BEFORE hitting store!
	callsBefore := env.profiles.calls
	resp = doReq(t, http.MethodPut, env.srv.URL+"/v1/profiles/"+testUserAlice, testSvcKey, map[string]string{
		HeaderExpectedScope: testScopeB,
	}, map[string]any{"traits": map[string]any{"tier": "pro"}})
	code = decodeErrorCode(t, resp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || code != CodeScopeMismatch {
		t.Fatalf("scope mismatch: status=%d code=%q", resp.StatusCode, code)
	}
	if got := resp.Header.Get(HeaderBoundScope); got != testScopeA {
		t.Fatalf("X-UI-Bound-Scope on mismatch = %q, want %q", got, testScopeA)
	}
	if env.profiles.calls != callsBefore {
		t.Fatalf("profile store was called despite scope mismatch")
	}

	// Pre-hashed admin key authenticates and echoes X-UI-Bound-Scope.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/feedback", testAdminKey, map[string]string{
		HeaderExpectedScope: testScopeA,
	}, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin key GET /v1/feedback = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get(HeaderBoundScope); got != testScopeA {
		t.Fatalf("X-UI-Bound-Scope = %q, want %q", got, testScopeA)
	}
}

func TestProfilesBehaviorFeedbackJourneyAndPolls(t *testing.T) {
	env := newTestEnv(t)

	// 1. Profiles upsert + get.
	resp := doReq(t, http.MethodPut, env.srv.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"traits":  map[string]any{"locale": "en", "tier": "pro"},
		"billing": map[string]any{"status": "active", "plan_key": "pro_monthly", "active": true},
		"consent": map[string]any{"email_marketing": true, "proactive_outreach": true, "topics": map[string]bool{"tips": true}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT profile = %d, want 200", resp.StatusCode)
	}
	var p profiles.Profile
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		t.Fatalf("decode profile: %v", err)
	}
	resp.Body.Close()
	if p.Scope != testScopeA || p.Traits["tier"] != "pro" || !p.Billing.Active || !p.Consent.ProactiveOutreach {
		t.Fatalf("unexpected profile: %+v", p)
	}

	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET profile = %d, want 200", resp.StatusCode)
	}
	resp.Body.Close()

	// 2. Events single (ingest key anonymous) + identify + batch + list + summary.
	visitorTok := "visitor_token_high_entropy_012345"
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"event":        "content_viewed",
		"anonymous_id": visitorTok,
		"subject":      map[string]any{"system": "contentkit", "type": "post", "id": "post_1"},
		"surface":      "web",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST event single = %d, want 202", resp.StatusCode)
	}
	resp.Body.Close()

	// Ingest key must reject server-only checkout_session_id.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"event":               "checkout_started",
		"anonymous_id":        visitorTok,
		"checkout_session_id": "cs_spoofed_123",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("POST event checkout_session_id with ingest key = %d, want 400", resp.StatusCode)
	}

	// Identify stitches anonymous event to Alice.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/identify", testSvcKey, nil, map[string]any{
		"user_id":      testUserAlice,
		"anonymous_id": visitorTok,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST identify = %d, want 200", resp.StatusCode)
	}
	var idResp struct {
		Backfilled int64 `json:"backfilled"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&idResp)
	resp.Body.Close()
	if idResp.Backfilled != 1 {
		t.Fatalf("backfilled = %d, want 1", idResp.Backfilled)
	}

	// Batch record with service key.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"events": []map[string]any{
			{"event": "content_completed", "user_id": testUserAlice, "subject": map[string]any{"system": "contentkit", "type": "post", "id": "post_1"}},
			{"event": "search_performed", "user_id": testUserAlice, "result_count": 0, "properties": map[string]any{"query": "go"}},
		},
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST events batch = %d, want 202", resp.StatusCode)
	}
	resp.Body.Close()

	// Search analytics routes: ingest key forbidden, service/admin allowed.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/analytics/search/no-results", testIngestKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest GET /v1/analytics/search/no-results = %d, want 403", resp.StatusCode)
	}
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/analytics/search/no-results", testSvcKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("service GET /v1/analytics/search/no-results = %d, want 200", resp.StatusCode)
	}
	var noResBody struct {
		Items []behavior.NoResultQuery `json:"items"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&noResBody)
	resp.Body.Close()
	if len(noResBody.Items) != 1 || noResBody.Items[0].Query != "go" {
		t.Fatalf("unexpected search no-results: %+v", noResBody)
	}
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/analytics/search/summary", testAdminKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin GET /v1/analytics/search/summary = %d, want 200", resp.StatusCode)
	}
	var searchSum behavior.SearchAnalyticsSummary
	_ = json.NewDecoder(resp.Body).Decode(&searchSum)
	resp.Body.Close()
	if searchSum.TotalSearches != 1 || searchSum.ZeroResultSearches != 1 {
		t.Fatalf("unexpected search summary: %+v", searchSum)
	}

	// List user events via GET /v1/events?user_id=...
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/events?user_id="+testUserAlice+"&limit=2", testSvcKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET events = %d, want 200", resp.StatusCode)
	}
	var listResp behavior.EventPage
	_ = json.NewDecoder(resp.Body).Decode(&listResp)
	resp.Body.Close()
	if len(listResp.Items) != 2 || listResp.NextCursor == "" || !listResp.HasMore {
		t.Fatalf("unexpected events list: len=%d next_cursor=%q has_more=%v", len(listResp.Items), listResp.NextCursor, listResp.HasMore)
	}

	// Profile behavioral summary via GET /v1/profiles/{user_id}/summary.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/profiles/"+testUserAlice+"/summary?subject_system=contentkit", testAdminKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET profile summary = %d, want 200", resp.StatusCode)
	}
	var summary behavior.UserSummary
	_ = json.NewDecoder(resp.Body).Decode(&summary)
	resp.Body.Close()
	if summary.TotalEvents != 2 || len(summary.RecentSubjects) != 1 || summary.RecentSubjects[0].EventCount != 2 {
		t.Fatalf("unexpected profile summary: %+v", summary)
	}

	// 3. Feedback record + list (aligned user_id + items/has_more).
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/feedback", testSvcKey, nil, map[string]any{
		"user_id": testUserAlice,
		"prompt":  "cancellation",
		"subject": map[string]any{"system": "openrails", "type": "subscription", "id": "sub_1"},
		"text":    "Too expensive right now",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST feedback = %d, want 201", resp.StatusCode)
	}
	resp.Body.Close()

	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/feedback?user_id="+testUserAlice+"&prompt=cancellation&subject_system=openrails&subject_type=subscription&subject_id=sub_1", testAdminKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET feedback = %d, want 200", resp.StatusCode)
	}
	var fbPage feedback.Page
	_ = json.NewDecoder(resp.Body).Decode(&fbPage)
	resp.Body.Close()
	if len(fbPage.Answers) != 1 || fbPage.Answers[0].Text != "Too expensive right now" || fbPage.Answers[0].CustomerID != testUserAlice {
		t.Fatalf("unexpected feedback page: %+v", fbPage)
	}

	// 4. Unified funnel event via /v1/events + funnel evaluation via /v1/funnels/evaluate.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"event":        "page_viewed",
		"anonymous_id": visitorTok,
		"path":         "/pricing",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST funnel event = %d, want 202", resp.StatusCode)
	}
	resp.Body.Close()

	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/funnels/evaluate", testAdminKey, nil, map[string]any{
		"steps": []map[string]any{
			{"name": "Landing", "event": "page_viewed", "path": "/pricing"},
			{"name": "CTA", "event": "cta_clicked"},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST funnels/evaluate = %d, want 200", resp.StatusCode)
	}
	var evalRes journey.EvaluatedFunnel
	_ = json.NewDecoder(resp.Body).Decode(&evalRes)
	resp.Body.Close()
	if len(evalRes.Steps) != 2 || evalRes.Steps[0].Actors != 10 {
		t.Fatalf("unexpected funnel evaluation: %+v", evalRes)
	}

	// 5. Flattened polls: admin create -> list -> vote -> close.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/polls", testAdminKey, nil, map[string]any{
		"question":    "Favorite language?",
		"max_choices": 1,
		"options":     []map[string]any{{"label": "Go"}, {"label": "TypeScript"}},
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/polls = %d, want 201", resp.StatusCode)
	}
	var q polls.Question
	_ = json.NewDecoder(resp.Body).Decode(&q)
	resp.Body.Close()
	if len(q.Options) != 2 {
		t.Fatalf("expected 2 poll options, got %+v", q)
	}

	// Ingest key may not pass include_closed=true on GET /v1/polls.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/polls?include_closed=true", testIngestKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest GET /v1/polls?include_closed=true = %d, want 403", resp.StatusCode)
	}

	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/polls/"+q.ID+"/vote", testSvcKey, map[string]string{
		HeaderUserID: testUserAlice,
	}, map[string]any{"option_ids": []string{q.Options[0].ID}})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST poll vote = %d, want 200", resp.StatusCode)
	}
	var voted polls.Question
	_ = json.NewDecoder(resp.Body).Decode(&voted)
	resp.Body.Close()
	if voted.TotalVoters != 1 || len(voted.ViewerChoices) != 1 || voted.ViewerChoices[0] != q.Options[0].ID {
		t.Fatalf("unexpected voted poll: %+v", voted)
	}

	// 6. DELETE /v1/profiles/{user_id} erases across every configured store.
	resp = doReq(t, http.MethodDelete, env.srv.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE profile = %d, want 204", resp.StatusCode)
	}
	if len(env.behavior.erased) != 1 || len(env.feedback.erased) != 1 || len(env.journey.erased) != 1 || len(env.polls.erased) != 1 {
		t.Fatalf("expected all subsystem stores to be erased: beh=%d fb=%d jrn=%d polls=%d",
			len(env.behavior.erased), len(env.feedback.erased), len(env.journey.erased), len(env.polls.erased))
	}

	// Subsequent profile upsert must be fenced (403).
	resp = doReq(t, http.MethodPut, env.srv.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"traits": map[string]any{"tier": "revived"},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("PUT erased profile = %d, want 403", resp.StatusCode)
	}
}

func TestParseAPIKeysEnv(t *testing.T) {
	keys, err := ParseAPIKeysEnv(`[{"scope":"site-a","role":"service","secret":"sec1"},{"scope":"site-b","role":"ingest","secret":"sec2"}]`)
	if err != nil || len(keys) != 2 || keys[0].Scope != "site-a" || keys[1].Role != RoleIngest {
		t.Fatalf("JSON ParseAPIKeysEnv: keys=%+v err=%v", keys, err)
	}

	keys, err = ParseAPIKeysEnv("site-a:service:sec1, site-a:admin:sec2")
	if err != nil || len(keys) != 2 || keys[0].Secret != "sec1" || keys[1].Role != RoleAdmin {
		t.Fatalf("CSV ParseAPIKeysEnv: keys=%+v err=%v", keys, err)
	}

	if _, err := ParseAPIKeysEnv("malformed-entry"); err == nil || !strings.Contains(err.Error(), "scope:role:secret") {
		t.Fatalf("expected format error, got %v", err)
	}
}

func (m *memBehaviorStore) ListByVisitor(_ context.Context, scope, visitorToken string, opts behavior.ListOptions) ([]behavior.Event, error) {
	h := behavior.HashVisitor(scope, visitorToken)
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []behavior.Event{}
	for i := len(m.events) - 1; i >= 0; i-- {
		ev := m.events[i]
		if ev.Scope != scope || !bytes.Equal(ev.VisitorHash, h) {
			continue
		}
		if opts.SubjectSystem != "" && (ev.Subject == nil || ev.Subject.System != opts.SubjectSystem) {
			continue
		}
		if opts.SubjectType != "" && (ev.Subject == nil || ev.Subject.Type != opts.SubjectType) {
			continue
		}
		out = append(out, ev)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			break
		}
	}
	return out, nil
}

func (m *memBehaviorStore) ListSubjectEvents(_ context.Context, scope string, opts behavior.ListOptions) ([]behavior.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []behavior.Event{}
	for i := len(m.events) - 1; i >= 0; i-- {
		ev := m.events[i]
		if ev.Scope != scope || ev.Subject == nil {
			continue
		}
		if opts.SubjectSystem != "" && ev.Subject.System != opts.SubjectSystem {
			continue
		}
		if opts.SubjectType != "" && ev.Subject.Type != opts.SubjectType {
			continue
		}
		if !opts.Since.IsZero() && ev.OccurredAt.Before(opts.Since) {
			continue
		}
		out = append(out, ev)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			break
		}
	}
	return out, nil
}

type memCatalogStore = catalog.MemoryStore

func newMemCatalogStore() *memCatalogStore {
	return catalog.NewMemoryStore()
}

func TestCatalogAndIntelligenceRoutes(t *testing.T) {
	env := newTestEnv(t)

	// Ingest key cannot mutate catalog or call server-to-server intelligence reads.
	resp := doReq(t, http.MethodPost, env.srv.URL+"/v1/catalog/items", testIngestKey, nil, map[string]any{
		"items": []map[string]any{{"system": "contentkit", "type": "gallery", "id": "g1", "title": "Blocked", "active": true}},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest POST /v1/catalog/items = %d, want 403", resp.StatusCode)
	}
	resp = doReq(t, http.MethodDelete, env.srv.URL+"/v1/catalog/items", testIngestKey, nil, map[string]any{
		"refs": []map[string]any{{"system": "contentkit", "type": "gallery", "id": "g1"}},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest DELETE /v1/catalog/items = %d, want 403", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/rankings", testIngestKey, nil, map[string]any{
		"system": "contentkit", "type": "gallery",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest POST /v1/rankings = %d, want 403", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/recommend", testIngestKey, nil, map[string]any{"user_id": testUserAlice})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest POST /v1/recommend = %d, want 403", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/search", testIngestKey, nil, map[string]any{"query": "cyber"})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest POST /v1/search = %d, want 403", resp.StatusCode)
	}

	// Service key upserts catalog items via POST /v1/catalog/items.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/catalog/items", testSvcKey, nil, map[string]any{
		"items": []map[string]any{
			{"system": "contentkit", "type": "gallery", "id": "g1", "title": "Cyber Dawn", "tags": []string{"sci-fi"}, "creators": []string{"nova"}, "active": true},
			{"system": "contentkit", "type": "gallery", "id": "g2", "title": "Cyber Dusk", "tags": []string{"sci-fi"}, "creators": []string{"nova"}, "active": true},
			{"system": "contentkit", "type": "gallery", "id": "g3", "title": "To Delete", "tags": []string{"misc"}, "active": true},
		},
	})
	var upRes struct {
		Accepted int   `json:"accepted"`
		Rejected []any `json:"rejected"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&upRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || upRes.Accepted != 3 || upRes.Rejected == nil || len(upRes.Rejected) != 0 {
		t.Fatalf("POST /v1/catalog/items = %d, res=%+v", resp.StatusCode, upRes)
	}

	// Record event for Alice on g1.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"event":   "content_favorited",
		"user_id": testUserAlice,
		"subject": map[string]any{"system": "contentkit", "type": "gallery", "id": "g1"},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST event = %d, want 202", resp.StatusCode)
	}

	// Admin and Service keys can call POST /v1/rankings, POST /v1/recommend, and POST /v1/search.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/rankings", testAdminKey, nil, map[string]any{
		"system": "contentkit", "type": "gallery", "limit": 5,
	})
	var rankRes recommend.RankingsResult
	_ = json.NewDecoder(resp.Body).Decode(&rankRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(rankRes.Items) != 3 || rankRes.Items[0].ID != "g1" || rankRes.RequestID == "" {
		t.Fatalf("POST /v1/rankings = %d, res=%+v", resp.StatusCode, rankRes)
	}

	// Service key calls POST /v1/recommend and POST /v1/search.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/recommend", testSvcKey, nil, map[string]any{
		"user_id": testUserAlice, "system": "contentkit", "type": "gallery", "exclude_seen": true,
	})
	var recRes recommend.RecommendResult
	_ = json.NewDecoder(resp.Body).Decode(&recRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(recRes.Items) != 2 || recRes.Items[0].ID != "g2" || recRes.RequestID == "" {
		t.Fatalf("POST /v1/recommend = %d, res=%+v", resp.StatusCode, recRes)
	}

	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/search", testSvcKey, nil, map[string]any{
		"query": "cyber", "user_id": testUserAlice,
	})
	var searchRes recommend.SearchResult
	_ = json.NewDecoder(resp.Body).Decode(&searchRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(searchRes.Items) != 2 || searchRes.RequestID == "" {
		t.Fatalf("POST /v1/search = %d, res=%+v", resp.StatusCode, searchRes)
	}

	// Admin key deletes g3.
	resp = doReq(t, http.MethodDelete, env.srv.URL+"/v1/catalog/items", testAdminKey, nil, map[string]any{
		"refs": []map[string]any{{"system": "contentkit", "type": "gallery", "id": "g3"}},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /v1/catalog/items = %d, want 200", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/rankings", testSvcKey, nil, map[string]any{
		"system": "contentkit", "type": "gallery",
	})
	rankRes = recommend.RankingsResult{}
	_ = json.NewDecoder(resp.Body).Decode(&rankRes)
	resp.Body.Close()
	if len(rankRes.Items) != 2 {
		t.Fatalf("expected 2 items after catalog delete, got %+v", rankRes.Items)
	}
}

func TestBatchPartialFailureAndCompositeEventCursor(t *testing.T) {
	env := newTestEnv(t)

	// 1. POST /v1/events partial failure: 2 valid + 1 invalid -> 202 with accepted=2, rejected=[index 1].
	sameTS := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	resp := doReq(t, http.MethodPost, env.srv.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"events": []map[string]any{
			{"event": "content_viewed", "user_id": testUserAlice, "item_id": "sku_1", "occurred_at": sameTS},
			{"event": "BAD EVENT!", "user_id": testUserAlice, "occurred_at": sameTS},
			{"event": "content_viewed", "user_id": testUserAlice, "item_id": "sku_2", "occurred_at": sameTS},
		},
	})
	var evBatch struct {
		Accepted int `json:"accepted"`
		Rejected []struct {
			Index   int    `json:"index"`
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"rejected"`
		Events []behavior.Event `json:"events"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&evBatch)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || evBatch.Accepted != 2 || len(evBatch.Rejected) != 1 || evBatch.Rejected[0].Index != 1 || len(evBatch.Events) != 2 {
		t.Fatalf("partial events batch = %d, body=%+v", resp.StatusCode, evBatch)
	}

	// 2. POST /v1/events all-rejected -> 400 with error + accepted=0 + rejected=[0,1].
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"events": []map[string]any{
			{"event": "BAD_1", "user_id": testUserAlice},
			{"event": "content_viewed"}, // missing user_id & anonymous_id
		},
	})
	var allRej struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
		Accepted int `json:"accepted"`
		Rejected []struct {
			Index int    `json:"index"`
			Code  string `json:"code"`
		} `json:"rejected"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&allRej)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || allRej.Error.Code != CodeInvalidRequest || allRej.Accepted != 0 || len(allRej.Rejected) != 2 {
		t.Fatalf("all-rejected events batch = %d, body=%+v", resp.StatusCode, allRej)
	}

	// 3. Composite (occurred_at, id) cursor pagination walks both identical-timestamp events without dropping any!
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/events?user_id="+testUserAlice+"&limit=1", testSvcKey, nil, nil)
	var p1 behavior.EventPage
	_ = json.NewDecoder(resp.Body).Decode(&p1)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(p1.Items) != 1 || !p1.HasMore || p1.NextCursor == "" {
		t.Fatalf("events page 1 = %d, %+v", resp.StatusCode, p1)
	}
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/events?user_id="+testUserAlice+"&limit=1&cursor="+p1.NextCursor, testSvcKey, nil, nil)
	var p2 behavior.EventPage
	_ = json.NewDecoder(resp.Body).Decode(&p2)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(p2.Items) != 1 || p2.HasMore || p2.NextCursor != "" || p2.Items[0].ID == p1.Items[0].ID {
		t.Fatalf("events page 2 = %d, %+v (page1 id=%s)", resp.StatusCode, p2, p1.Items[0].ID)
	}
	// Cursor cannot cross filters.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/events?event=content_viewed&limit=1&cursor="+p1.NextCursor, testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("cursor across filters = %d, want 400", resp.StatusCode)
	}

	// 4. POST /v1/catalog/items partial failure + default system/type on simple {id, title, tags}.
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/catalog/items", testSvcKey, nil, map[string]any{
		"items": []map[string]any{
			{"id": "sku_1", "title": "Simple Item", "tags": []string{"featured"}, "active": true},
			{"id": "", "title": "Missing ID"},
		},
	})
	var catBatch struct {
		Accepted int `json:"accepted"`
		Rejected []struct {
			Index int    `json:"index"`
			Code  string `json:"code"`
		} `json:"rejected"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&catBatch)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || catBatch.Accepted != 1 || len(catBatch.Rejected) != 1 || catBatch.Rejected[0].Index != 1 {
		t.Fatalf("partial catalog upsert = %d, body=%+v", resp.StatusCode, catBatch)
	}
	if _, err := env.catalog.Get(t.Context(), testScopeA, catalog.DefaultSystem, catalog.DefaultType, "sku_1"); err != nil {
		t.Fatalf("simple catalog item not defaulted to (catalog, item): %v", err)
	}

	// 5. DELETE /v1/catalog/items partial failure + all-rejected 400.
	resp = doReq(t, http.MethodDelete, env.srv.URL+"/v1/catalog/items", testSvcKey, nil, map[string]any{
		"refs": []map[string]any{
			{"id": "sku_1"},
			{"id": ""},
		},
	})
	catBatch.Accepted = 0
	catBatch.Rejected = nil
	_ = json.NewDecoder(resp.Body).Decode(&catBatch)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || catBatch.Accepted != 1 || len(catBatch.Rejected) != 1 || catBatch.Rejected[0].Index != 1 {
		t.Fatalf("partial catalog delete = %d, body=%+v", resp.StatusCode, catBatch)
	}
	resp = doReq(t, http.MethodDelete, env.srv.URL+"/v1/catalog/items", testSvcKey, nil, map[string]any{
		"refs": []map[string]any{{"id": ""}},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("all-rejected catalog delete = %d, want 400", resp.StatusCode)
	}

	// 6. New immediate delete/unpublish routes: RoleIngest forbidden, RoleService allowed.
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPost, "/v1/catalog/items/delete", map[string]any{"refs": []map[string]any{{"id": "sku_2"}}}},
		{http.MethodPost, "/v1/catalog/items/unpublish", map[string]any{"refs": []map[string]any{{"id": "sku_2"}}}},
		{http.MethodDelete, "/v1/catalog/items/contentkit/gallery/sku_2", nil},
		{http.MethodPost, "/v1/catalog/items/contentkit/gallery/sku_2/unpublish", nil},
	} {
		r := doReq(t, tc.method, env.srv.URL+tc.path, testIngestKey, nil, tc.body)
		r.Body.Close()
		if r.StatusCode != http.StatusForbidden {
			t.Fatalf("ingest %s %s = %d, want 403", tc.method, tc.path, r.StatusCode)
		}
	}

	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/catalog/items", testSvcKey, nil, map[string]any{
		"items": []map[string]any{
			{"system": "contentkit", "type": "gallery", "id": "sku_2", "title": "Item Two", "active": true},
			{"system": "contentkit", "type": "gallery", "id": "sku_3", "title": "Item Three", "active": true},
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("seed sku_2/sku_3 = %d", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, env.srv.URL+"/v1/catalog/items/contentkit/gallery/sku_2/unpublish", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("single unpublish = %d, want 204", resp.StatusCode)
	}
	resp = doReq(t, http.MethodDelete, env.srv.URL+"/v1/catalog/items/contentkit/gallery/sku_3", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("single delete = %d, want 204", resp.StatusCode)
	}
}

type stubServerActivity struct {
	mu       sync.Mutex
	rows     []activity.Row
	erased   []uuid.UUID
	eraseErr error
}

func (s *stubServerActivity) Add(_ string, rows ...activity.Row) {
	s.mu.Lock()
	s.rows = append(s.rows, rows...)
	s.mu.Unlock()
}
func (s *stubServerActivity) Flush(context.Context) error { return nil }
func (s *stubServerActivity) Start()                      {}
func (s *stubServerActivity) Close(context.Context) error { return nil }
func (s *stubServerActivity) Erase(_ context.Context, _ string, subjects []uuid.UUID, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.eraseErr != nil {
		return s.eraseErr
	}
	s.erased = append(s.erased, subjects...)
	return nil
}
func (s *stubServerActivity) DeleteErased(context.Context, string, time.Time) (time.Time, error) {
	return time.Time{}, nil
}

func TestServerActivityRoutingAndFailClosedErasure(t *testing.T) {
	beh := newMemBehaviorStore()
	prof := newMemProfileStore()
	act := &stubServerActivity{}

	srv, err := New(Config{
		Keys:           []APIKey{{Scope: testScopeA, Secret: testSvcKey, Role: RoleService}},
		Profiles:       prof,
		Behavior:       beh,
		ActivityWriter: act,
		ActivityEraser: act,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Single content_viewed routes to ActivityWriter with zero behavior_events write.
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"event":   "content_viewed",
		"user_id": testUserAlice,
		"item_id": "11111111-1111-4111-8111-111111111111",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("single content_viewed = %d, want 202", resp.StatusCode)
	}
	if len(beh.events) != 0 {
		t.Fatalf("expected 0 behavior_events writes, got %d", len(beh.events))
	}
	if len(act.rows) != 1 || act.rows[0].Action != activity.ActionOpen {
		t.Fatalf("expected 1 ActionOpen row, got %+v", act.rows)
	}

	// Unified ClickHouse routing (#42): cta_clicked ALSO routes to ActivityWriter with ZERO behavior_events writes.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"event":   "cta_clicked",
		"user_id": testUserAlice,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("single cta_clicked = %d, want 202", resp.StatusCode)
	}
	if len(beh.events) != 0 {
		t.Fatalf("expected 0 behavior_events writes when ActivityWriter attached, got %+v", beh.events)
	}
	if len(act.rows) != 2 || act.rows[1].Action != activity.ActionStep || act.rows[1].Event != string(behavior.KindCTAClicked) {
		t.Fatalf("expected 2nd row ActionStep cta_clicked, got %+v", act.rows)
	}

	// Fail-closed ActivityEraser error returns 500 on DELETE /v1/profiles/{user_id}.
	act.eraseErr = errors.New("clickhouse replica down")
	resp = doReq(t, http.MethodDelete, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("fail-closed erase = %d, want 500", resp.StatusCode)
	}

	// When ActivityEraser succeeds, DELETE /v1/profiles/{user_id} returns 204 and records account subject.
	act.eraseErr = nil
	resp = doReq(t, http.MethodDelete, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("erase = %d, want 204", resp.StatusCode)
	}
	wantAcct := activity.SubjectUUID(testScopeA, testUserAlice, nil)
	if !slices.Contains(act.erased, wantAcct) {
		t.Fatalf("erased subjects = %v, want %s", act.erased, wantAcct)
	}
}

func TestServerQueryTokenAuthNonBypassableForcedFiltersAndIdentityLocking(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalogStore()
	beh := newMemBehaviorStore()
	prof := newMemProfileStore()

	keyA := querytoken.SigningKey{Scope: testScopeA, Secret: []byte("server-test-query-secret-alpha-012345"), Name: "v1"}
	keyB := querytoken.SigningKey{Scope: testScopeB, Secret: []byte("server-test-query-secret-beta--012345"), Name: "v1"}

	srv, err := New(Config{
		Keys: []APIKey{
			{Scope: testScopeA, Secret: testSvcKey, Role: RoleService},
			{Scope: testScopeA, Secret: testIngestKey, Role: RoleIngest},
		},
		QueryTokenKeys: []querytoken.SigningKey{keyA, keyB},
		Profiles:       prof,
		Behavior:       beh,
		Catalog:        cat,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Seed 4 items: all_ages + r18, plus seen and hidden items for Alice.
	if err := cat.Upsert(t.Context(), testScopeA,
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_safe_1", Title: "Starlight Safe One",
			Tags: []string{"sci-fi"}, Facets: map[string][]string{"rating": {"all_ages"}},
			Card: map[string]any{"slug": "safe-1"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_safe_seen", Title: "Starlight Safe Seen",
			Tags: []string{"sci-fi"}, Facets: map[string][]string{"rating": {"all_ages"}},
			Card: map[string]any{"slug": "safe-seen"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_safe_hidden", Title: "Starlight Safe Hidden",
			Tags: []string{"sci-fi"}, Facets: map[string][]string{"rating": {"all_ages"}},
			Card: map[string]any{"slug": "safe-hidden"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_r18", Title: "Starlight Restricted",
			Tags: []string{"sci-fi"}, Facets: map[string][]string{"rating": {"r18"}},
			Card: map[string]any{"slug": "r18"}, Active: true,
		},
	); err != nil {
		t.Fatal(err)
	}
	if _, err := beh.Record(t.Context(), behavior.EventInput{
		Scope: testScopeA, Event: behavior.KindContentViewed, UserID: testUserAlice,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_safe_seen"}, OccurredAt: now.Add(-time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := beh.Record(t.Context(), behavior.EventInput{
		Scope: testScopeA, Event: behavior.KindContentHidden, UserID: testUserAlice,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_safe_hidden"},
		Value:   behavior.Float64(1), OccurredAt: now.Add(-30 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	signerA, err := querytoken.NewSigner(keyA)
	if err != nil {
		t.Fatal(err)
	}
	signerA.WithNow(func() time.Time { return now })

	aliceAnon := "alice_anon_token_0123456789abcdef"
	tok, err := signerA.Sign(querytoken.Claims{
		UserID:        testUserAlice,
		AnonymousID:   aliceAnon,
		ForcedFilters: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Non-discovery endpoints MUST reject query tokens with 401.
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPost, "/v1/catalog/items", map[string]any{"items": []map[string]any{{"id": "x", "title": "X"}}}},
		{http.MethodGet, "/v1/profiles/" + testUserAlice, nil},
		{http.MethodPost, "/v1/events", map[string]any{"event": "content_viewed", "user_id": testUserAlice}},
		{http.MethodGet, "/v1/polls", nil},
	} {
		resp := doReq(t, tc.method, ts.URL+tc.path, tok, nil, tc.body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("query token on non-discovery %s %s = %d, want 401", tc.method, tc.path, resp.StatusCode)
		}
	}

	// 2. Non-bypassable forced_filters: attempting to OR rating=r18 still excludes g_r18!
	// Also tests X-UI-Bound-Scope + ExcludeSeen + ExcludeHidden with locked token identity.
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/search", tok, map[string]string{
		HeaderExpectedScope: testScopeA,
	}, map[string]any{
		"query":          "Starlight",
		"exclude_seen":   true,
		"exclude_hidden": true,
		"filter": map[string]any{
			"or": []map[string]any{
				{"facet_eq": map[string]any{"key": "rating", "value": "r18"}},
				{"facet_eq": map[string]any{"key": "rating", "value": "all_ages"}},
			},
		},
	})
	var sRes recommend.SearchResult
	_ = json.NewDecoder(resp.Body).Decode(&sRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get(HeaderBoundScope) != testScopeA {
		t.Fatalf("POST /v1/search with query token = %d bound=%q, want 200/%q", resp.StatusCode, resp.Header.Get(HeaderBoundScope), testScopeA)
	}
	if len(sRes.Items) != 1 || sRes.Items[0].ID != "g_safe_1" {
		t.Fatalf("forced_filters + exclude_seen/hidden leaked items: %+v", sRes.Items)
	}

	// 3. Depth-4 user filter combined with forced_filters succeeds cleanly (ComposeForcedFilters depth allowance).
	depth4User := map[string]any{
		"and": []map[string]any{{
			"or": []map[string]any{{
				"not": map[string]any{
					"facet_eq": map[string]any{"key": "rating", "value": "r18"},
				},
			}},
		}},
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/rankings", tok, nil, map[string]any{
		"exclude_seen":   true,
		"exclude_hidden": true,
		"filter":         depth4User,
	})
	var rRes recommend.RankingsResult
	_ = json.NewDecoder(resp.Body).Decode(&rRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(rRes.Items) != 1 || rRes.Items[0].ID != "g_safe_1" {
		t.Fatalf("depth-4 user + forced filter rankings = %d items=%+v", resp.StatusCode, rRes.Items)
	}

	// Depth-5 user filter is rejected with 400 before composition.
	depth5User := map[string]any{"not": depth4User}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/rankings", tok, nil, map[string]any{"filter": depth5User})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("depth-5 user filter = %d, want 400", resp.StatusCode)
	}

	// 4. Identity locking: mismatched body or header user_id / anonymous_id rejected with 403!
	otherUser := "7a8b9c0d-1e2f-4a3b-8c5d-6e7f8a9b0c1d"
	for _, tc := range []struct {
		name    string
		headers map[string]string
		body    map[string]any
	}{
		{"body user_id mismatch", nil, map[string]any{"user_id": otherUser}},
		{"header user_id mismatch", map[string]string{HeaderUserID: otherUser}, map[string]any{}},
		{"body anonymous_id mismatch", nil, map[string]any{"anonymous_id": "other_anon_token_0123456789"}},
		{"header anonymous_id mismatch", map[string]string{HeaderAnonymousID: "other_anon_token_0123456789"}, map[string]any{}},
	} {
		r := doReq(t, http.MethodPost, ts.URL+"/v1/recommend", tok, tc.headers, tc.body)
		r.Body.Close()
		if r.StatusCode != http.StatusForbidden {
			t.Fatalf("%s = %d, want 403", tc.name, r.StatusCode)
		}
	}

	// 5. X-UI-Expected-Scope mismatch rejected with 403 scope_mismatch.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/rankings", tok, map[string]string{HeaderExpectedScope: testScopeB}, map[string]any{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("scope mismatch = %d, want 403", resp.StatusCode)
	}

	// 6. AllowedEndpoints restriction returns 403 on disallowed endpoint.
	searchOnlyTok, err := signerA.Sign(querytoken.Claims{
		AllowedEndpoints: []string{querytoken.EndpointSearch},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/recommend", searchOnlyTok, nil, map[string]any{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("disallowed endpoint = %d, want 403", resp.StatusCode)
	}

	// 7. Expired token rejected with 401.
	expiredTok, err := signerA.Sign(querytoken.Claims{
		IssuedAt:  now.Add(-20 * time.Minute).Unix(),
		ExpiresAt: now.Add(-5 * time.Minute).Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/rankings", expiredTok, nil, map[string]any{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expired token = %d, want 401", resp.StatusCode)
	}

	// 8. RoleIngest API key still rejected with 403 on discovery endpoints.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/search", testIngestKey, nil, map[string]any{"query": "Starlight"})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest key on /v1/search = %d, want 403", resp.StatusCode)
	}
}

type stubEventQueryStore struct {
	stubServerActivity
	listCalls       int
	funnelCalls     int
	searchCalls     int
	eventUsageCalls int
}

func (s *stubEventQueryStore) ListEvents(_ context.Context, scope string, opts behavior.ListEventsOptions, _ []activity.Link) (behavior.EventPage, error) {
	s.listCalls++
	return behavior.EventPage{
		Items: []behavior.Event{
			{
				ID:         "0194b4a0-0000-7000-8000-000000000001",
				Scope:      scope,
				Event:      behavior.KindCTAClicked,
				UserID:     opts.UserID,
				OccurredAt: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
			},
		},
	}, nil
}

func (s *stubEventQueryStore) HasMatchingEvent(context.Context, activity.HasMatchingEventQuery) (bool, error) {
	return false, nil
}

func (s *stubEventQueryStore) SubjectsMatchingEvent(context.Context, activity.SubjectsMatchingEventQuery) ([]uuid.UUID, error) {
	return []uuid.UUID{}, nil
}

func (s *stubEventQueryStore) Conversions(context.Context, activity.ConversionsQuery) ([]activity.ConversionRecord, error) {
	return []activity.ConversionRecord{}, nil
}

func (s *stubEventQueryStore) EvaluateFunnel(_ context.Context, p journey.EvaluateFunnelParams, _ []activity.Link) (journey.EvaluatedFunnel, error) {
	s.funnelCalls++
	counts := make([]int64, len(p.Steps))
	for i := range counts {
		counts[i] = int64(len(p.Steps) - i)
	}
	return journey.EvaluatedFunnel{
		WindowSeconds: p.WindowSeconds,
		Steps:         journey.ComputeEvaluatedSteps(p.Steps, counts),
	}, nil
}

func (s *stubEventQueryStore) SearchAnalytics(_ context.Context, scope string, _ behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	s.searchCalls++
	return behavior.SearchAnalyticsSummary{
		Scope:              scope,
		TotalSearches:      4,
		ZeroResultSearches: 1,
		ZeroResultRate:     0.25,
		TopQueries:         []behavior.TopSearchQuery{{Query: "starlight", Count: 3}},
		TopNoResultQueries: []behavior.NoResultQuery{{Query: "missing", Count: 1}},
	}, nil
}

func (s *stubEventQueryStore) EventUsage(_ context.Context, scope string, _ behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	s.eventUsageCalls++
	return behavior.EventUsageSummary{
		Scope:           scope,
		TotalEvents:     12,
		UniqueSubjects:  5,
		UniqueUsers:     3,
		UniqueAnonymous: 2,
		ByKind:          []behavior.EventKindCount{{Kind: behavior.KindContentViewed, Action: "open", Count: 8, UniqueSubjects: 4}},
		BySurface:       []behavior.EventSurfaceCount{{Surface: "web", Count: 12}},
		Daily:           []behavior.EventUsageBucket{{Day: "2026-12-10", TotalEvents: 12, UniqueSubjects: 5, Searches: 4}},
	}, nil
}

func TestServerEventSchemaRoutesRoleIngestAndActivityEventsAutoDetect(t *testing.T) {
	beh := newMemBehaviorStore()
	prof := newMemProfileStore()
	eq := &stubEventQueryStore{}

	srv, err := New(Config{
		Keys: []APIKey{
			{Scope: testScopeA, Secret: testSvcKey, Role: RoleService},
			{Scope: testScopeA, Secret: testIngestKey, Role: RoleIngest},
			{Scope: testScopeA, Secret: testAdminKey, Role: RoleAdmin},
		},
		Profiles:       prof,
		Behavior:       beh,
		ActivityWriter: eq,
		ActivityEraser: eq, // implements activity.EventQueryStore -> auto-detected!
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	vtok := "vis_0123456789abcdef0123456789abcdef"

	// 1. RoleIngest rejected with 403 forbidden on ServerOnly single event (checkout_paid).
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"event":        "checkout_paid",
		"anonymous_id": vtok,
	})
	code := decodeErrorCode(t, resp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || code != CodeForbidden {
		t.Fatalf("RoleIngest checkout_paid = %d (%s), want 403 forbidden", resp.StatusCode, code)
	}

	// RoleIngest all-forbidden batch returns 403 forbidden.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"events": []map[string]any{
			{"event": "checkout_paid", "anonymous_id": vtok},
			{"event": "commerce.purchase", "anonymous_id": vtok},
		},
	})
	code = decodeErrorCode(t, resp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || code != CodeForbidden {
		t.Fatalf("RoleIngest all-forbidden batch = %d (%s), want 403 forbidden", resp.StatusCode, code)
	}

	// RoleIngest mixed batch accepts browser event and rejects ServerOnly event with code="forbidden".
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"events": []map[string]any{
			{"event": "checkout_started", "anonymous_id": vtok},
			{"event": "checkout_paid", "anonymous_id": vtok},
		},
	})
	var batchOut struct {
		Accepted int `json:"accepted"`
		Rejected []struct {
			Index int    `json:"index"`
			Code  string `json:"code"`
		} `json:"rejected"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&batchOut)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || batchOut.Accepted != 1 || len(batchOut.Rejected) != 1 || batchOut.Rejected[0].Code != CodeForbidden {
		t.Fatalf("RoleIngest mixed batch = %d %+v", resp.StatusCode, batchOut)
	}

	// RoleService allowed to record ServerOnly checkout_paid.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"event":          "checkout_paid",
		"user_id":        testUserAlice,
		"value":          49.0,
		"value_currency": "USD",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("RoleService checkout_paid = %d, want 202", resp.StatusCode)
	}

	// 2. Role enforcement on /v1/events/schema:
	// GET: RoleService & RoleAdmin allowed, RoleIngest 403.
	// POST / PUT: RoleAdmin only, RoleService & RoleIngest 403.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/events/schema", testIngestKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("GET /v1/events/schema as RoleIngest = %d, want 403", resp.StatusCode)
	}
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/events/schema", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/events/schema as RoleService = %d, want 200", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events/schema", testSvcKey, nil, map[string]any{
		"rules": []map[string]any{{"event": "custom_a", "signal": "step"}},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("POST /v1/events/schema as RoleService = %d, want 403", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPut, ts.URL+"/v1/events/schema", testSvcKey, nil, map[string]any{
		"strict": true, "rules": []map[string]any{},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("PUT /v1/events/schema as RoleService = %d, want 403", resp.StatusCode)
	}

	// Admin registers custom rules + enables strict mode.
	resp = doReq(t, http.MethodPut, ts.URL+"/v1/events/schema", testAdminKey, nil, map[string]any{
		"strict": true,
		"rules": []map[string]any{
			{"event": "custom_vip", "signal": "conversion", "weight": 5.0, "server_only": true},
		},
	})
	var spec behavior.SchemaSpec
	_ = json.NewDecoder(resp.Body).Decode(&spec)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !spec.Strict || len(spec.Rules) != 1 || spec.Rules[0].Event != "custom_vip" {
		t.Fatalf("PUT /v1/events/schema = %d %+v", resp.StatusCode, spec)
	}

	// Strict mode rejects unregistered event with 400, rejects custom_vip for RoleIngest with 403.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"event":   "unregistered_typo",
		"user_id": testUserAlice,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("strict unregistered event = %d, want 400", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"event":        "custom_vip",
		"anonymous_id": vtok,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("RoleIngest custom_vip = %d, want 403", resp.StatusCode)
	}

	// 3. Verify auto-detected ActivityEvents handles ListEvents, ProfileSummary, SearchAnalytics, SearchNoResults, EvaluateFunnel.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/events?user_id="+testUserAlice, testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || eq.listCalls != 1 {
		t.Fatalf("GET /v1/events = %d, listCalls=%d", resp.StatusCode, eq.listCalls)
	}
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/profiles/"+testUserAlice+"/summary", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || eq.listCalls != 2 {
		t.Fatalf("GET /v1/profiles/summary = %d, listCalls=%d", resp.StatusCode, eq.listCalls)
	}
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/analytics/search/summary", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || eq.searchCalls != 1 {
		t.Fatalf("GET /v1/analytics/search/summary = %d, searchCalls=%d", resp.StatusCode, eq.searchCalls)
	}
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/analytics/search/no-results", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || eq.searchCalls != 2 {
		t.Fatalf("GET /v1/analytics/search/no-results = %d, searchCalls=%d", resp.StatusCode, eq.searchCalls)
	}
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/analytics/events/summary", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || eq.eventUsageCalls != 1 {
		t.Fatalf("GET /v1/analytics/events/summary = %d, eventUsageCalls=%d", resp.StatusCode, eq.eventUsageCalls)
	}
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/analytics/events/summary", testIngestKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest GET /v1/analytics/events/summary = %d, want 403", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/funnels/evaluate", testSvcKey, nil, map[string]any{
		"window_seconds": 3600,
		"steps": []map[string]any{
			{"name": "View", "event": "page_viewed"},
			{"name": "Buy", "event": "checkout_paid"},
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || eq.funnelCalls != 1 {
		t.Fatalf("POST /v1/funnels/evaluate = %d, funnelCalls=%d", resp.StatusCode, eq.funnelCalls)
	}
}

func TestServerDiscoveryCompletenessSystemLockSimilarAndEmptySearchGuard(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalogStore()
	act := &stubServerActivity{}

	t1 := now.Add(-48 * time.Hour)
	t2 := now.Add(-24 * time.Hour)
	_ = cat.Upsert(t.Context(), testScopeA,
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_seed", Title: "Aurora Seed",
			Tags: []string{"sci-fi", "mecha"}, Creators: []string{"rin"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 40},
			PublishedAt: &t1, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_match", Title: "Aurora Match",
			Tags: []string{"sci-fi", "mecha"}, Creators: []string{"rin"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 80},
			PublishedAt: &t2, Active: true,
		},
		catalog.Item{
			System: "other_sys", Type: "gallery", ID: "g_other", Title: "Aurora Other System",
			Tags: []string{"sci-fi", "mecha"}, Creators: []string{"rin"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 99},
			PublishedAt: &t2, Active: true,
		},
	)

	qtKey := querytoken.SigningKey{
		Scope:  testScopeA,
		Secret: []byte("server-system-lock-secret-key-0123456789"),
	}
	signer, err := querytoken.NewSigner(qtKey)
	if err != nil {
		t.Fatal(err)
	}
	signer.WithNow(func() time.Time { return now })

	srv, err := New(Config{
		Keys:           []APIKey{{Scope: testScopeA, Role: RoleService, Secret: testSvcKey}},
		QueryTokenKeys: []querytoken.SigningKey{qtKey},
		Catalog:        cat,
		ActivityWriter: act,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. System-locked query token stamps system="contentkit" when omitted and rejects system="other_sys" with 403 across ALL 4 endpoints.
	sysTok, err := signer.Sign(querytoken.Claims{
		System: "contentkit",
		UserID: testUserAlice,
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		path string
		body map[string]any
	}{
		{"/v1/search", map[string]any{"query": "", "system": "other_sys"}},
		{"/v1/recommend", map[string]any{"system": "other_sys"}},
		{"/v1/rankings", map[string]any{"system": "other_sys"}},
		{"/v1/similar", map[string]any{"system": "other_sys", "type": "gallery", "id": "g_seed"}},
	} {
		resp := doReq(t, http.MethodPost, ts.URL+tc.path, sysTok, nil, tc.body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s with mismatched system = %d, want 403", tc.path, resp.StatusCode)
		}
	}

	// Omitted system on /v1/search empty-query browse stamps "contentkit" (excluding g_other) and does NOT log ActionSearch!
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/search", sysTok, nil, map[string]any{
		"query":            "",
		"sort":             "numeric:pages:desc",
		"facets_requested": []string{"tags"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty-query browse = %d, want 200", resp.StatusCode)
	}
	var browseRes recommend.SearchResult
	if err := json.NewDecoder(resp.Body).Decode(&browseRes); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if browseRes.Total != 2 || browseRes.HasMore || len(browseRes.Items) != 2 || browseRes.Items[0].ID != "g_match" {
		t.Fatalf("system-locked browse unexpected: %+v", browseRes)
	}
	if len(act.rows) != 0 {
		t.Fatalf("empty-query browse MUST NOT log ActionSearch, got %d rows: %+v", len(act.rows), act.rows)
	}

	// Non-empty query DOES log ActionSearch.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/search", sysTok, nil, map[string]any{"query": "Aurora"})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(act.rows) != 1 || act.rows[0].Action != activity.ActionSearch {
		t.Fatalf("non-empty search should log 1 ActionSearch row, status=%d rows=%+v", resp.StatusCode, act.rows)
	}

	// 2. POST /v1/similar works with system-locked token (stamping system="contentkit"), excludes g_seed and g_other, returns 404 on missing seed.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/similar", sysTok, nil, map[string]any{
		"type":             "gallery",
		"id":               "g_seed",
		"facets_requested": []string{"tags"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/similar = %d, want 200", resp.StatusCode)
	}
	var simRes recommend.SimilarResult
	if err := json.NewDecoder(resp.Body).Decode(&simRes); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if simRes.Total != 1 || len(simRes.Items) != 1 || simRes.Items[0].ID != "g_match" {
		t.Fatalf("POST /v1/similar unexpected: %+v", simRes)
	}

	resp = doReq(t, http.MethodPost, ts.URL+"/v1/similar", sysTok, nil, map[string]any{
		"type": "gallery",
		"id":   "missing-seed",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("POST /v1/similar missing seed = %d, want 404", resp.StatusCode)
	}

	// 3. AllowedEndpoints without "similar" rejects POST /v1/similar with 403.
	noSimTok, err := signer.Sign(querytoken.Claims{
		AllowedEndpoints: []string{querytoken.EndpointSearch},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/similar", noSimTok, nil, map[string]any{
		"system": "contentkit", "type": "gallery", "id": "g_seed",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("POST /v1/similar with search-only token = %d, want 403", resp.StatusCode)
	}
}

type stubReadingStateStore struct {
	mu          sync.Mutex
	items       map[string]activity.ReadingState
	seq         int64
	lastUser    string
	lastKind    string
	lastDeleted string
}

func (s *stubReadingStateStore) ApplyReadingStates(_ context.Context, scope string, deltas []activity.ReadingStateDelta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.items == nil {
		s.items = map[string]activity.ReadingState{}
	}
	now := time.Now().UTC()
	for _, d := range deltas {
		s.seq++
		var ls *time.Time
		if !d.LastSeen.IsZero() {
			t := d.LastSeen.UTC()
			ls = &t
		}
		s.items[scope+":"+d.UserID.String()+":"+d.ContentID.String()] = activity.ReadingState{
			Scope:       scope,
			UserID:      d.UserID.String(),
			ContentID:   d.ContentID.String(),
			ContentKind: d.ContentKind,
			VersionID:   d.VersionID,
			LastSeen:    ls,
			Outcome:     d.Outcome,
			Furthest:    d.Furthest,
			Position:    d.Position,
			UpdatedAt:   now,
			ChangeSeq:   s.seq,
		}
	}
	return nil
}

func (s *stubReadingStateStore) ListReadingState(_ context.Context, scope, userID string, opts activity.ListReadingStateOptions) (activity.ReadingStatePage, error) {
	if _, err := activity.ValidateListReadingStateOptions(scope, userID, opts); err != nil {
		return activity.ReadingStatePage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastUser = userID
	s.lastKind = opts.ContentKind
	out := []activity.ReadingState{}
	for _, it := range s.items {
		if it.Scope == scope && it.UserID == userID && it.DeletedAt == nil {
			out = append(out, it)
		}
	}
	return activity.ReadingStatePage{Items: out}, nil
}

func (s *stubReadingStateStore) DeleteReadingState(_ context.Context, scope, userID, contentID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastUser = userID
	s.lastDeleted = contentID
	k := scope + ":" + userID + ":" + contentID
	if it, ok := s.items[k]; ok && it.DeletedAt == nil {
		now := time.Now().UTC()
		s.seq++
		it.DeletedAt = &now
		it.UpdatedAt = now
		it.ChangeSeq = s.seq
		s.items[k] = it
	}
	return nil
}

func (s *stubReadingStateStore) ClearReadingState(_ context.Context, scope, userID, contentKind string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastUser = userID
	s.lastKind = contentKind
	var n int64
	now := time.Now().UTC()
	for k, it := range s.items {
		if it.Scope == scope && it.UserID == userID && it.DeletedAt == nil && (contentKind == "" || it.ContentKind == contentKind) {
			s.seq++
			t := now
			it.DeletedAt = &t
			it.UpdatedAt = t
			it.ChangeSeq = s.seq
			s.items[k] = it
			n++
		}
	}
	return n, nil
}

func (s *stubReadingStateStore) ListReadingStateChanges(_ context.Context, scope string, opts activity.ListReadingStateChangesOptions) (activity.ReadingStateChangesPage, error) {
	norm, err := activity.ValidateListReadingStateChangesOptions(scope, opts)
	if err != nil {
		return activity.ReadingStateChangesPage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []activity.ReadingState{}
	for _, it := range s.items {
		if it.Scope != scope {
			continue
		}
		if norm.UserID != "" && it.UserID != norm.UserID {
			continue
		}
		if norm.Cursor != nil && it.ChangeSeq <= norm.Cursor.Seq {
			continue
		}
		out = append(out, it)
	}
	return activity.ReadingStateChangesPage{
		Changes:    out,
		NextCursor: activity.EncodeReadingStateChangeCursor(scope, norm.UserID, s.seq),
	}, nil
}

func TestReadingStateRoutesAuthQueryParamsAndWebhooks(t *testing.T) {
	const whSecret = "whsec_server_reading_state_test_secret"
	var whMu sync.Mutex
	var whEvents []string
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		if err := webhook.Verify(whSecret, r.Header, buf.Bytes(), webhook.DefaultMaxSkew); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		whMu.Lock()
		whEvents = append(whEvents, r.Header.Get(webhook.HeaderEvent))
		whMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	rsStore := &stubReadingStateStore{}
	srv, err := New(Config{
		Keys: []APIKey{
			{Scope: testScopeA, Role: RoleService, Secret: testSvcKey},
			{Scope: testScopeA, Role: RoleAdmin, Secret: testAdminKey},
			{Scope: testScopeA, Role: RoleIngest, Secret: testIngestKey},
		},
		Behavior:          newMemBehaviorStore(),
		ReadingStateStore: rsStore,
		WebhookDispatcher: webhook.NewDispatcher(webhook.DispatcherConfig{AllowLoopback: true}),
		ReadingStateWebhooks: []ReadingStateWebhookConfig{
			{Scope: testScopeA, Endpoint: webhook.Endpoint{URL: whSrv.URL, Secret: whSecret}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	contentID := "11111111-2222-4333-8444-555555555555"

	// 1. RoleIngest is forbidden on /v1/reading-state and /v1/reading-state/changes.
	for _, path := range []string{"/v1/reading-state?user_id=" + testUserAlice, "/v1/reading-state/changes"} {
		resp := doReq(t, http.MethodGet, ts.URL+path, testIngestKey, nil, nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("ingest key GET %s = %d, want 403", path, resp.StatusCode)
		}
	}

	// 2. Missing user_id or conflicting header vs query returns 400.
	resp := doReq(t, http.MethodGet, ts.URL+"/v1/reading-state", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing user_id = %d, want 400", resp.StatusCode)
	}
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/reading-state?user_id=7a8b9c0d-1e2f-4a3b-8c5d-6e7f8a9b0c1d", testSvcKey, map[string]string{
		HeaderUserID: testUserAlice,
	}, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("conflicting header vs query user_id = %d, want 400", resp.StatusCode)
	}

	// 3. Record signed-in event -> Flush -> query with ?user_id=... and RoleAdmin.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"event":   "content_progress",
		"user_id": testUserAlice,
		"subject": map[string]any{"system": "contentkit", "type": "gallery", "id": contentID},
		"properties": map[string]any{
			"version_id": "v9",
			"furthest":   4,
			"current":    4,
			"length":     10,
			"unit":       "page",
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /v1/events = %d, want 202", resp.StatusCode)
	}
	if err := srv.ReadingState().Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	resp = doReq(t, http.MethodGet, ts.URL+"/v1/reading-state?user_id="+testUserAlice, testAdminKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/reading-state?user_id = %d, want 200", resp.StatusCode)
	}
	var listPage activity.ReadingStatePage
	if err := json.NewDecoder(resp.Body).Decode(&listPage); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(listPage.Items) != 1 || listPage.Items[0].ContentID != contentID || listPage.Items[0].VersionID != "v9" {
		t.Fatalf("GET /v1/reading-state items = %+v", listPage.Items)
	}

	// 4. DELETE /v1/reading-state/{content_id} -> 204, DELETE /v1/reading-state -> 200 {"deleted": 0}.
	resp = doReq(t, http.MethodDelete, ts.URL+"/v1/reading-state/"+contentID, testSvcKey, map[string]string{
		HeaderUserID: testUserAlice,
	}, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE /v1/reading-state/{content_id} = %d, want 204", resp.StatusCode)
	}
	resp = doReq(t, http.MethodDelete, ts.URL+"/v1/reading-state?content_kind=gallery", testSvcKey, map[string]string{
		HeaderUserID: testUserAlice,
	}, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /v1/reading-state = %d, want 200", resp.StatusCode)
	}
	var clr struct {
		Deleted int64 `json:"deleted"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&clr); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if clr.Deleted != 0 {
		t.Fatalf("DELETE /v1/reading-state deleted = %d, want 0", clr.Deleted)
	}

	// 5. GET /v1/reading-state/changes returns tombstone + NextCursor.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/reading-state/changes", testSvcKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/reading-state/changes = %d, want 200", resp.StatusCode)
	}
	var chgPage activity.ReadingStateChangesPage
	if err := json.NewDecoder(resp.Body).Decode(&chgPage); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(chgPage.Changes) != 1 || chgPage.Changes[0].DeletedAt == nil || chgPage.NextCursor == "" {
		t.Fatalf("GET /v1/reading-state/changes = %+v", chgPage)
	}

	// 6. Close drains async webhook deliveries cleanly -> both updated & deleted verified!
	if err := srv.Close(context.Background()); err != nil {
		t.Fatalf("srv.Close: %v", err)
	}
	whMu.Lock()
	gotEvents := slices.Clone(whEvents)
	whMu.Unlock()
	if !slices.Contains(gotEvents, activity.WebhookEventReadingStateUpdated) ||
		!slices.Contains(gotEvents, activity.WebhookEventReadingStateDeleted) {
		t.Fatalf("expected both reading_state.updated & deleted webhooks, got %v", gotEvents)
	}
}

type noIDListCatalogStore struct {
	catalog.Store
}

func TestListCatalogIDsRouteAuthValidationAndPagination(t *testing.T) {
	env := newTestEnv(t)

	if err := env.catalog.Upsert(context.Background(), testScopeA,
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_03", Title: "Three", Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_01", Title: "One", Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_02", Title: "Two", Active: false},
		catalog.Item{System: "contentkit", Type: "video", ID: "v_01", Title: "Vid", Active: true},
	); err != nil {
		t.Fatalf("Upsert alpha: %v", err)
	}
	if err := env.catalog.Upsert(context.Background(), testScopeB,
		catalog.Item{System: "contentkit", Type: "gallery", ID: "beta_01", Title: "Beta", Active: true},
	); err != nil {
		t.Fatalf("Upsert beta: %v", err)
	}

	// 1. RoleIngest -> 403.
	resp := doReq(t, http.MethodGet, env.srv.URL+"/v1/catalog/items/ids", testIngestKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest key GET /v1/catalog/items/ids = %d, want 403", resp.StatusCode)
	}

	// 2. Keyset pagination with RoleService + filters.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/catalog/items/ids?system=contentkit&item_type=gallery&limit=1", testSvcKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("page 1 status = %d, want 200", resp.StatusCode)
	}
	var p1 catalog.ListCatalogIDsResult
	if err := json.NewDecoder(resp.Body).Decode(&p1); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !slices.Equal(p1.IDs, []string{"g_01"}) || !p1.HasMore || p1.NextAfterID != "g_01" {
		t.Fatalf("page 1 = %+v", p1)
	}

	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/catalog/items/ids?system=contentkit&item_type=gallery&limit=1&after_id="+p1.NextAfterID, testAdminKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("page 2 status = %d, want 200", resp.StatusCode)
	}
	var p2 catalog.ListCatalogIDsResult
	if err := json.NewDecoder(resp.Body).Decode(&p2); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !slices.Equal(p2.IDs, []string{"g_03"}) || p2.HasMore || p2.NextAfterID != "" {
		t.Fatalf("page 2 = %+v", p2)
	}

	// 3. include_unpublished=true includes g_02.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/catalog/items/ids?item_type=gallery&include_unpublished=true", testSvcKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("include_unpublished status = %d, want 200", resp.StatusCode)
	}
	var unpub catalog.ListCatalogIDsResult
	if err := json.NewDecoder(resp.Body).Decode(&unpub); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !slices.Equal(unpub.IDs, []string{"g_01", "g_02", "g_03"}) {
		t.Fatalf("include_unpublished = %+v", unpub)
	}

	// 4. Scope isolation: testBetaKey only sees beta_01.
	resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/catalog/items/ids", testBetaKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("beta status = %d, want 200", resp.StatusCode)
	}
	var betaRes catalog.ListCatalogIDsResult
	if err := json.NewDecoder(resp.Body).Decode(&betaRes); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !slices.Equal(betaRes.IDs, []string{"beta_01"}) {
		t.Fatalf("beta scope IDs = %+v, want [beta_01]", betaRes)
	}

	// 5. Invalid query params -> 400.
	for _, qs := range []string{"limit=abc", "limit=-1", "limit=2001", "include_unpublished=maybe"} {
		resp = doReq(t, http.MethodGet, env.srv.URL+"/v1/catalog/items/ids?"+qs, testSvcKey, nil, nil)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("GET /v1/catalog/items/ids?%s = %d, want 400", qs, resp.StatusCode)
		}
	}

	// 6. Store without IDListStore -> 501.
	sNoID, err := New(Config{
		Keys:    []APIKey{{Scope: testScopeA, Secret: testSvcKey, Role: RoleService}},
		Catalog: noIDListCatalogStore{Store: catalog.NewMemoryStore()},
	})
	if err != nil {
		t.Fatal(err)
	}
	tsNoID := httptest.NewServer(sNoID)
	defer tsNoID.Close()
	resp = doReq(t, http.MethodGet, tsNoID.URL+"/v1/catalog/items/ids", testSvcKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("no IDListStore status = %d, want 501", resp.StatusCode)
	}
}
