package embedded_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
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
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
	"github.com/open-rails/user-intelligence/server"
	"github.com/open-rails/user-intelligence/webhook"
)

const (
	parityScope     = "site-a"
	parityAliceID   = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	parityBobID     = "7a8b9c0d-1e2f-4a3b-8c5d-6e7f8a9b0c1d"
	parityCharlieID = "9b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e"
	paritySvcKey    = "ui_svc_parity_secret_key_001"
)

// parityMemoryStore implements all server & embedded in-memory store contracts
// so both embedded.NewWithStores and server.New run on identical semantics.
type parityMemoryStore struct {
	mu           sync.Mutex
	now          func() time.Time
	profiles     map[string]profiles.Profile
	erased       map[string]bool
	behavior     []behavior.Event
	behLinks     map[string]string // scope:hexhash -> userID
	catalog      *catalog.MemoryStore
	feedback     []feedback.Answer
	questions    map[string]polls.Question
	suppressions []client.Suppression
	deliveries   []outbox.DeliverySummary
	delivUsers   map[string]string // deliveryID -> userID
	pruned       int
}

func newParityMemoryStore(now func() time.Time) *parityMemoryStore {
	return &parityMemoryStore{
		now:        now,
		profiles:   map[string]profiles.Profile{},
		erased:     map[string]bool{},
		behLinks:   map[string]string{},
		catalog:    catalog.NewMemoryStore().WithNow(now),
		questions:  map[string]polls.Question{},
		delivUsers: map[string]string{},
	}
}

// --- Profiles ---

func (m *parityMemoryStore) Get(_ context.Context, scope, userID string) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.profiles[scope+":"+userID]
	if !ok {
		return profiles.Profile{}, profiles.ErrNotFound
	}
	return p, nil
}

func (m *parityMemoryStore) UpsertTraits(_ context.Context, scope, userID string, traits map[string]any) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scope + ":" + userID
	if m.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	clean, err := profiles.ValidateTraits(traits)
	if err != nil {
		return profiles.Profile{}, err
	}
	now := m.now().UTC()
	p, ok := m.profiles[k]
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
	m.profiles[k] = p
	return p, nil
}

func (m *parityMemoryStore) UpdateBilling(_ context.Context, scope, userID string, b profiles.Billing) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scope + ":" + userID
	if m.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	vb, err := profiles.ValidateBilling(b)
	if err != nil {
		return profiles.Profile{}, err
	}
	now := m.now().UTC()
	p, ok := m.profiles[k]
	if !ok {
		p = profiles.Profile{Scope: scope, UserID: userID, CreatedAt: now}
	}
	p.Billing = vb
	p.UpdatedAt = now
	m.profiles[k] = p
	return p, nil
}

func (m *parityMemoryStore) SetConsent(_ context.Context, scope, userID string, c profiles.Consent) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scope + ":" + userID
	if m.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	vc, err := profiles.ValidateConsent(c)
	if err != nil {
		return profiles.Profile{}, err
	}
	now := m.now().UTC()
	p, ok := m.profiles[k]
	if !ok {
		p = profiles.Profile{Scope: scope, UserID: userID, CreatedAt: now}
	}
	p.Consent = vc
	p.UpdatedAt = now
	m.profiles[k] = p
	return p, nil
}

func (m *parityMemoryStore) SetTimezone(_ context.Context, scope, userID, tz string) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scope + ":" + userID
	if m.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	cleanTZ, err := profiles.ValidateTimezone(tz)
	if err != nil {
		return profiles.Profile{}, err
	}
	now := m.now().UTC()
	p, ok := m.profiles[k]
	if !ok {
		p = profiles.Profile{Scope: scope, UserID: userID, CreatedAt: now}
	}
	p.Timezone = cleanTZ
	p.UpdatedAt = now
	m.profiles[k] = p
	return p, nil
}

func (m *parityMemoryStore) Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error) {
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

func (m *parityMemoryStore) EraseUser(ctx context.Context, scope, userID string) error {
	_, err := m.EraseUserReturningHashes(ctx, scope, userID)
	return err
}

func (m *parityMemoryStore) EraseUserReturningHashes(_ context.Context, scope, userID string) ([][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scope + ":" + userID
	now := m.now().UTC()
	m.erased[k] = true

	// Erase profile.
	p := m.profiles[k]
	p.Scope = scope
	p.UserID = userID
	p.Traits = nil
	p.Billing = profiles.Billing{}
	p.Consent = profiles.Consent{}
	p.Timezone = ""
	p.ErasedAt = &now
	p.UpdatedAt = now
	m.profiles[k] = p

	// Erase suppressions for userID in scope.
	keptSups := m.suppressions[:0]
	for _, s := range m.suppressions {
		if s.Scope == scope && s.UserID == userID {
			continue
		}
		keptSups = append(keptSups, s)
	}
	m.suppressions = keptSups

	// Erase behavior events & visitor links for userID.
	var erasedHashes [][]byte
	for lk, uid := range m.behLinks {
		if uid == userID {
			if rawHex, ok := cutPrefix(lk, scope+":"); ok {
				if dec, err := hex.DecodeString(rawHex); err == nil {
					erasedHashes = append(erasedHashes, dec)
				}
				delete(m.behLinks, lk)
			}
		}
	}
	kept := m.behavior[:0]
	for _, ev := range m.behavior {
		if ev.Scope == scope && ev.UserID == userID {
			continue
		}
		if ev.Scope == scope && hasMatchingHash(ev.VisitorHash, erasedHashes) {
			continue
		}
		kept = append(kept, ev)
	}
	m.behavior = kept

	// Blank feedback text and stamp ErasedAt.
	for i := range m.feedback {
		if m.feedback[i].CustomerID == userID {
			m.feedback[i].Text = ""
			t := now
			m.feedback[i].ErasedAt = &t
		}
	}
	return erasedHashes, nil
}

func cutPrefix(s, prefix string) (string, bool) {
	if len(s) >= len(prefix) && s[:len(prefix)] == prefix {
		return s[len(prefix):], true
	}
	return "", false
}

func hasMatchingHash(h []byte, list [][]byte) bool {
	if len(h) == 0 {
		return false
	}
	for _, candidate := range list {
		if bytes.Equal(h, candidate) {
			return true
		}
	}
	return false
}

// --- Behavior ---

func (m *parityMemoryStore) Record(_ context.Context, in behavior.EventInput) (behavior.Event, error) {
	ev, err := behavior.Validate(in)
	if err != nil {
		return behavior.Event{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ev.ID = uuid.NewString()
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = m.now().UTC()
	}
	if ev.UserID == "" && len(ev.VisitorHash) > 0 {
		if uid, ok := m.behLinks[ev.Scope+":"+hex.EncodeToString(ev.VisitorHash)]; ok {
			ev.UserID = uid
		}
	}
	m.behavior = append(m.behavior, ev)
	return ev, nil
}

func (m *parityMemoryStore) RecordBatch(ctx context.Context, inputs []behavior.EventInput) ([]behavior.Event, error) {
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

func (m *parityMemoryStore) Identify(_ context.Context, scope, userID, visitorToken string) (int64, error) {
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
	m.mu.Lock()
	defer m.mu.Unlock()
	m.behLinks[scope+":"+hex.EncodeToString(h)] = uid
	var n int64
	for i := range m.behavior {
		if m.behavior[i].Scope == scope && m.behavior[i].UserID == "" && bytes.Equal(m.behavior[i].VisitorHash, h) {
			m.behavior[i].UserID = uid
			n++
		}
	}
	return n, nil
}

func (m *parityMemoryStore) filterEventsLocked(scope string, opts behavior.ListOptions, match func(behavior.Event) bool) []behavior.Event {
	out := []behavior.Event{}
	for i := len(m.behavior) - 1; i >= 0; i-- {
		ev := m.behavior[i]
		if ev.Scope != scope || !match(ev) {
			continue
		}
		if len(opts.Kinds) > 0 && !slices.Contains(opts.Kinds, ev.Event) {
			continue
		}
		if opts.SubjectSystem != "" && (ev.Subject == nil || ev.Subject.System != opts.SubjectSystem) {
			continue
		}
		if opts.SubjectType != "" && (ev.Subject == nil || ev.Subject.Type != opts.SubjectType) {
			continue
		}
		if opts.Surface != "" && ev.Surface != opts.Surface {
			continue
		}
		if !opts.Since.IsZero() && ev.OccurredAt.Before(opts.Since) {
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
	return out
}

func (m *parityMemoryStore) ListByUser(_ context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.filterEventsLocked(scope, opts, func(ev behavior.Event) bool { return ev.UserID == userID }), nil
}

func (m *parityMemoryStore) ListByVisitor(_ context.Context, scope, visitorToken string, opts behavior.ListOptions) ([]behavior.Event, error) {
	h := behavior.HashVisitor(scope, visitorToken)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.filterEventsLocked(scope, opts, func(ev behavior.Event) bool { return bytes.Equal(ev.VisitorHash, h) }), nil
}

func (m *parityMemoryStore) ListSubjectEvents(_ context.Context, scope string, opts behavior.ListOptions) ([]behavior.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.filterEventsLocked(scope, opts, func(ev behavior.Event) bool { return ev.Subject != nil }), nil
}

func (m *parityMemoryStore) ListEventsPage(_ context.Context, scope string, opts behavior.ListEventsOptions) (behavior.EventPage, error) {
	norm, err := behavior.ValidateListEventsOptions(scope, opts)
	if err != nil {
		return behavior.EventPage{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	matched := make([]behavior.Event, 0, len(m.behavior))
	for _, ev := range m.behavior {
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
		if norm.Cursor != nil {
			if ev.OccurredAt.After(norm.Cursor.At) {
				continue
			}
			if ev.OccurredAt.Equal(norm.Cursor.At) && ev.ID >= norm.Cursor.ID {
				continue
			}
		}
		matched = append(matched, ev)
	}
	sort.Slice(matched, func(i, j int) bool {
		if !matched[i].OccurredAt.Equal(matched[j].OccurredAt) {
			return matched[i].OccurredAt.After(matched[j].OccurredAt)
		}
		return matched[i].ID > matched[j].ID
	})
	page := behavior.EventPage{Items: []behavior.Event{}}
	if len(matched) > norm.Limit {
		page.HasMore = true
		matched = matched[:norm.Limit]
		last := matched[len(matched)-1]
		page.NextCursor = behavior.EncodeEventCursor(norm.Scope, norm.Filter, last.OccurredAt, last.ID)
	}
	page.Items = append(page.Items, matched...)
	return page, nil
}

func (m *parityMemoryStore) RecentSubjects(_ context.Context, scope, userID, system string, kinds []behavior.Kind, limit int) ([]behavior.RecentSubject, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	type agg struct {
		rs behavior.RecentSubject
	}
	byKey := map[string]*agg{}
	for _, ev := range m.behavior {
		if ev.Scope != scope || ev.UserID != userID || ev.Subject == nil {
			continue
		}
		if system != "" && ev.Subject.System != system {
			continue
		}
		if len(kinds) > 0 && !slices.Contains(kinds, ev.Event) {
			continue
		}
		k := ev.Subject.System + "|" + ev.Subject.Type + "|" + ev.Subject.ID
		a, ok := byKey[k]
		if !ok {
			a = &agg{rs: behavior.RecentSubject{
				Subject:        *ev.Subject,
				LastEvent:      ev.Event,
				LastValue:      ev.Value,
				LastOccurredAt: ev.OccurredAt,
			}}
			byKey[k] = a
		}
		a.rs.EventCount++
		if !ev.OccurredAt.Before(a.rs.LastOccurredAt) {
			a.rs.LastOccurredAt = ev.OccurredAt
			a.rs.LastEvent = ev.Event
			a.rs.LastValue = ev.Value
		}
	}
	out := make([]behavior.RecentSubject, 0, len(byKey))
	for _, a := range byKey {
		out = append(out, a.rs)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastOccurredAt.Equal(out[j].LastOccurredAt) {
			return out[i].LastOccurredAt.After(out[j].LastOccurredAt)
		}
		return out[i].Subject.ID < out[j].Subject.ID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *parityMemoryStore) SearchNoResults(_ context.Context, scope string, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byQuery := map[string]*behavior.NoResultQuery{}
	for _, ev := range m.behavior {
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
		if !out[i].LastSeenAt.Equal(out[j].LastSeenAt) {
			return out[i].LastSeenAt.After(out[j].LastSeenAt)
		}
		return out[i].Query < out[j].Query
	})
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultSearchAnalyticsLimit
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *parityMemoryStore) SearchAnalytics(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	top, err := m.SearchNoResults(ctx, scope, opts)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var total, zero, clicks, clickedSearches, posCount int64
	var posSum, rrSum float64
	for _, s := range m.behavior {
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
		for _, c := range m.behavior {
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
	var sincePtr, untilPtr *time.Time
	if !opts.Since.IsZero() {
		t := opts.Since.UTC()
		sincePtr = &t
	}
	if !opts.Until.IsZero() {
		t := opts.Until.UTC()
		untilPtr = &t
	}
	sum := behavior.SearchAnalyticsSummary{
		Scope:              scope,
		Since:              sincePtr,
		Until:              untilPtr,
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

func (m *parityMemoryStore) EventUsage(_ context.Context, scope string, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byKind := map[behavior.Kind]*behavior.EventKindCount{}
	kindSubjects := map[behavior.Kind]map[string]struct{}{}
	bySurface := map[string]int64{}
	byDay := map[string]*behavior.EventUsageBucket{}
	daySubjects := map[string]map[string]struct{}{}
	subjects := map[string]struct{}{}
	users := map[string]struct{}{}
	anon := map[string]struct{}{}
	var total int64
	for _, ev := range m.behavior {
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
		var subjKey string
		if ev.UserID != "" {
			subjKey = "u:" + ev.UserID
			users[ev.UserID] = struct{}{}
		} else {
			subjKey = "v:" + string(ev.VisitorHash)
			anon[string(ev.VisitorHash)] = struct{}{}
		}
		subjects[subjKey] = struct{}{}
		kc := byKind[ev.Event]
		if kc == nil {
			kc = &behavior.EventKindCount{Kind: ev.Event}
			byKind[ev.Event] = kc
			kindSubjects[ev.Event] = map[string]struct{}{}
		}
		kc.Count++
		kindSubjects[ev.Event][subjKey] = struct{}{}
		bySurface[ev.Surface]++
		day := ev.OccurredAt.UTC().Format("2006-01-02")
		db := byDay[day]
		if db == nil {
			db = &behavior.EventUsageBucket{Day: day}
			byDay[day] = db
			daySubjects[day] = map[string]struct{}{}
		}
		db.TotalEvents++
		daySubjects[day][subjKey] = struct{}{}
		if ev.Event == behavior.KindSearchPerformed {
			db.Searches++
		}
	}
	kinds := make([]behavior.EventKindCount, 0, len(byKind))
	for k, kc := range byKind {
		kc.UniqueSubjects = int64(len(kindSubjects[k]))
		kinds = append(kinds, *kc)
	}
	sort.Slice(kinds, func(i, j int) bool {
		if kinds[i].Count != kinds[j].Count {
			return kinds[i].Count > kinds[j].Count
		}
		return kinds[i].Kind < kinds[j].Kind
	})
	surfaces := make([]behavior.EventSurfaceCount, 0, len(bySurface))
	for sf, cnt := range bySurface {
		surfaces = append(surfaces, behavior.EventSurfaceCount{Surface: sf, Count: cnt})
	}
	sort.Slice(surfaces, func(i, j int) bool {
		if surfaces[i].Count != surfaces[j].Count {
			return surfaces[i].Count > surfaces[j].Count
		}
		return surfaces[i].Surface < surfaces[j].Surface
	})
	daily := make([]behavior.EventUsageBucket, 0, len(byDay))
	for d, b := range byDay {
		b.UniqueSubjects = int64(len(daySubjects[d]))
		daily = append(daily, *b)
	}
	sort.Slice(daily, func(i, j int) bool {
		return daily[i].Day < daily[j].Day
	})
	return behavior.EventUsageSummary{
		Scope:           scope,
		TotalEvents:     total,
		UniqueSubjects:  int64(len(subjects)),
		UniqueUsers:     int64(len(users)),
		UniqueAnonymous: int64(len(anon)),
		ByKind:          kinds,
		BySurface:       surfaces,
		Daily:           daily,
	}, nil
}

func (m *parityMemoryStore) RunPruner(ctx context.Context, _ time.Duration) error {
	m.mu.Lock()
	m.pruned++
	m.mu.Unlock()
	<-ctx.Done()
	return ctx.Err()
}

// --- Catalog ---

type parityCatalog struct{ m *parityMemoryStore }

func (c parityCatalog) Upsert(ctx context.Context, scope string, items ...catalog.Item) error {
	return c.m.catalog.Upsert(ctx, scope, items...)
}
func (c parityCatalog) Delete(ctx context.Context, scope string, refs ...catalog.DeleteRef) error {
	return c.m.catalog.Delete(ctx, scope, refs...)
}
func (c parityCatalog) SetActive(ctx context.Context, scope string, active bool, refs ...catalog.DeleteRef) error {
	return c.m.catalog.SetActive(ctx, scope, active, refs...)
}
func (c parityCatalog) Get(ctx context.Context, scope, system, itemType, id string) (catalog.Item, error) {
	return c.m.catalog.Get(ctx, scope, system, itemType, id)
}
func (c parityCatalog) List(ctx context.Context, scope string, filter catalog.ListFilter) (catalog.ItemPage, error) {
	return c.m.catalog.List(ctx, scope, filter)
}
func (c parityCatalog) ListByIDs(ctx context.Context, scope string, ids []string, filter catalog.ListFilter) ([]catalog.Item, error) {
	return c.m.catalog.ListByIDs(ctx, scope, ids, filter)
}
func (c parityCatalog) ListKinds(ctx context.Context, scope, system string) ([]string, error) {
	return c.m.catalog.ListKinds(ctx, scope, system)
}
func (c parityCatalog) Browse(ctx context.Context, scope string, q catalog.BrowseQuery) (catalog.BrowseResult, error) {
	return c.m.catalog.Browse(ctx, scope, q)
}
func (c parityCatalog) CountAndFacets(ctx context.Context, scope string, q catalog.BrowseQuery) (int, map[string][]catalog.FacetCount, error) {
	return c.m.catalog.CountAndFacets(ctx, scope, q)
}
func (c parityCatalog) ListCatalogIDs(ctx context.Context, q catalog.ListCatalogIDsQuery) (catalog.ListCatalogIDsResult, error) {
	return c.m.catalog.ListCatalogIDs(ctx, q)
}

// --- Feedback ---

type parityFeedback struct{ m *parityMemoryStore }

func (f parityFeedback) Record(_ context.Context, _ string, in feedback.Input) (feedback.Answer, error) {
	in, err := feedback.Validate(in)
	if err != nil {
		return feedback.Answer{}, err
	}
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	ans := feedback.Answer{
		ID:         uuid.NewString(),
		CustomerID: in.CustomerID,
		Prompt:     in.Prompt,
		Subject:    in.Subject,
		Text:       in.Text,
		Producer:   in.Producer,
		CreatedAt:  f.m.now().UTC(),
	}
	f.m.feedback = append(f.m.feedback, ans)
	return ans, nil
}

func (f parityFeedback) List(_ context.Context, _ string, opts feedback.ListOptions) (feedback.Page, error) {
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	out := []feedback.Answer{}
	for _, a := range f.m.feedback {
		if opts.CustomerID != "" && a.CustomerID != opts.CustomerID {
			continue
		}
		if opts.Prompt != "" && a.Prompt != opts.Prompt {
			continue
		}
		out = append(out, a)
	}
	return feedback.Page{Answers: out}, nil
}

// --- Polls ---

type parityPolls struct{ m *parityMemoryStore }

func (p parityPolls) CreateQuestion(_ context.Context, in polls.CreateQuestionInput) (polls.Question, error) {
	in, err := polls.ValidateCreateQuestion(in)
	if err != nil {
		return polls.Question{}, err
	}
	p.m.mu.Lock()
	defer p.m.mu.Unlock()
	qid := uuid.NewString()
	opts := make([]polls.Option, len(in.Options))
	for i, o := range in.Options {
		opts[i] = polls.Option{ID: uuid.NewString(), QuestionID: qid, Label: o.Label, Position: i}
	}
	now := p.m.now().UTC()
	liveAt := in.LiveAt
	if liveAt.IsZero() {
		liveAt = now
	}
	q := polls.Question{
		ID: qid, Scope: in.Scope, Question: in.Question, Language: in.Language,
		MaxChoices: in.MaxChoices, IsActive: *in.IsActive, LiveAt: liveAt, ClosesAt: in.ClosesAt,
		Options: opts, ViewerChoices: []string{}, CreatedAt: now, UpdatedAt: now,
	}
	p.m.questions[qid] = q
	return q, nil
}

func (p parityPolls) CloseQuestion(_ context.Context, scope, qid string) (polls.Question, error) {
	p.m.mu.Lock()
	defer p.m.mu.Unlock()
	q, ok := p.m.questions[qid]
	if !ok || q.Scope != scope {
		return polls.Question{}, polls.ErrNotFound
	}
	now := p.m.now().UTC()
	q.IsActive = false
	q.ClosesAt = &now
	p.m.questions[qid] = q
	return q, nil
}

func (p parityPolls) ListQuestions(_ context.Context, opts polls.ListQuestionsOptions) (polls.QuestionPage, error) {
	scope, err := polls.ValidateScope(opts.Scope)
	if err != nil {
		return polls.QuestionPage{}, err
	}
	opts.Scope = scope
	if opts.Limit < 0 || opts.Limit > polls.MaxListLimit {
		return polls.QuestionPage{}, polls.ErrInvalid
	}
	limit := opts.Limit
	if limit == 0 {
		limit = polls.DefaultListLimit
	}
	fp := polls.QuestionFilterFingerprint(opts.Language, opts.Subject, opts.IncludeClosed, opts.IncludeInactive)
	var cur *polls.QuestionCursor
	if rawCur := strings.TrimSpace(opts.Cursor); rawCur != "" {
		dec, derr := polls.DecodeQuestionCursor(rawCur, scope, fp)
		if derr != nil {
			return polls.QuestionPage{}, derr
		}
		cur = &dec
	}
	p.m.mu.Lock()
	defer p.m.mu.Unlock()
	now := p.m.now().UTC()
	out := []polls.Question{}
	for _, q := range p.m.questions {
		if q.Scope != scope {
			continue
		}
		if opts.Language != "" && q.Language != opts.Language {
			continue
		}
		if !opts.IncludeInactive && (!q.IsActive || q.LiveAt.After(now)) {
			continue
		}
		if !opts.IncludeClosed && q.ClosesAt != nil && !q.ClosesAt.After(now) {
			continue
		}
		if cur != nil {
			if q.LiveAt.After(cur.LiveAt) {
				continue
			}
			if q.LiveAt.Equal(cur.LiveAt) && q.ID >= cur.ID {
				continue
			}
		}
		out = append(out, q)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LiveAt.Equal(out[j].LiveAt) {
			return out[i].LiveAt.After(out[j].LiveAt)
		}
		return out[i].ID > out[j].ID
	})
	page := polls.QuestionPage{Items: []polls.Question{}}
	if len(out) > limit {
		page.HasMore = true
		out = out[:limit]
		last := out[len(out)-1]
		page.NextCursor = polls.EncodeQuestionCursor(scope, fp, last.LiveAt, last.ID)
	}
	page.Items = append(page.Items, out...)
	return page, nil
}

func (p parityPolls) GetQuestion(_ context.Context, scope, qid string, _ polls.ViewerRef) (polls.Question, error) {
	p.m.mu.Lock()
	defer p.m.mu.Unlock()
	q, ok := p.m.questions[qid]
	if !ok || q.Scope != scope {
		return polls.Question{}, polls.ErrNotFound
	}
	return q, nil
}

func (p parityPolls) Vote(_ context.Context, in polls.VoteInput) (polls.Question, error) {
	v, err := polls.ValidateVote(in)
	if err != nil {
		return polls.Question{}, err
	}
	p.m.mu.Lock()
	defer p.m.mu.Unlock()
	q, ok := p.m.questions[v.QuestionID]
	if !ok || q.Scope != v.Scope {
		return polls.Question{}, polls.ErrNotFound
	}
	q.TotalVoters++
	for i := range q.Options {
		if slices.Contains(v.OptionIDs, q.Options[i].ID) {
			q.Options[i].VoteCount++
			q.TotalVotes++
			q.Options[i].VoterShare = polls.ComputeVoterShare(q.Options[i].VoteCount, q.TotalVoters)
		}
	}
	q.ViewerChoices = append([]string(nil), v.OptionIDs...)
	p.m.questions[q.ID] = q
	return q, nil
}

// --- Deliverability ---

type parityDeliverability struct{ m *parityMemoryStore }

func (d parityDeliverability) recordEvents(scope string, events []client.DeliverabilityEvent) client.DeliverabilityIngestResult {
	d.m.mu.Lock()
	defer d.m.mu.Unlock()
	now := d.m.now().UTC()
	var res client.DeliverabilityIngestResult
	for _, ev := range events {
		ch := ev.Channel
		reason := ""
		addr := ""
		switch ev.Kind {
		case client.DeliverabilitySoftBounce:
			res.Ignored++
			continue
		case client.DeliverabilityHardBounce:
			if ch == "" {
				ch = outbox.ChannelEmail
			}
			reason, addr = outbox.ReasonHardBounce, ev.Email
		case client.DeliverabilitySpamComplaint:
			if ch == "" {
				ch = outbox.ChannelEmail
			}
			reason, addr = outbox.ReasonSpamComplaint, ev.Email
		case client.DeliverabilityUnsubscribe:
			if ch == "" {
				ch = outbox.ChannelEmail
			}
			reason, addr = outbox.ReasonUnsubscribe, ev.Email
		case client.DeliverabilitySMSStop:
			ch, reason, addr = outbox.ChannelSMS, outbox.ReasonSMSStop, ev.Phone
		case client.DeliverabilitySMSStart:
			ch, addr = outbox.ChannelSMS, ev.Phone
			h := hex.EncodeToString(outbox.HashDestination(scope, ch, addr))
			for i := range d.m.suppressions {
				s := &d.m.suppressions[i]
				if s.Scope == scope && s.Channel == ch && s.Reason == outbox.ReasonSMSStop && s.LiftedAt == nil &&
					((ev.UserID != "" && s.UserID == ev.UserID) || (h != "" && s.DestinationHash == h)) {
					t := now
					s.LiftedAt = &t
					res.Lifted++
				}
			}
			res.Processed++
			continue
		case client.DeliverabilityDiscordDMClosed:
			ch, reason, addr = outbox.ChannelDiscordDM, outbox.ReasonDiscordDMClosed, ev.DiscordUserID
		}
		h := hex.EncodeToString(outbox.HashDestination(scope, ch, addr))
		d.m.suppressions = append(d.m.suppressions, client.Suppression{
			ID:              uuid.NewString(),
			Scope:           scope,
			Channel:         ch,
			UserID:          ev.UserID,
			DestinationHash: h,
			Reason:          reason,
			Source:          ev.Source,
			CreatedAt:       now,
		})
		res.Suppressed++
		res.Processed++
	}
	return res
}

func (d parityDeliverability) RecordDeliverabilityEvents(_ context.Context, scope string, events []client.DeliverabilityEvent) (client.DeliverabilityIngestResult, error) {
	return d.recordEvents(scope, events), nil
}

func (d parityDeliverability) ListSuppressions(_ context.Context, scope string, opts client.ListSuppressionsOptions) ([]client.Suppression, error) {
	d.m.mu.Lock()
	defer d.m.mu.Unlock()
	out := []client.Suppression{}
	for i := len(d.m.suppressions) - 1; i >= 0; i-- {
		s := d.m.suppressions[i]
		if s.Scope != scope {
			continue
		}
		if !opts.IncludeLifted && s.LiftedAt != nil {
			continue
		}
		if opts.Channel != "" && s.Channel != opts.Channel {
			continue
		}
		if opts.UserID != "" && s.UserID != opts.UserID {
			continue
		}
		if opts.Reason != "" && s.Reason != opts.Reason {
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

func (d parityDeliverability) LiftSuppression(_ context.Context, scope string, req client.LiftSuppressionRequest) (int64, error) {
	d.m.mu.Lock()
	defer d.m.mu.Unlock()
	now := d.m.now().UTC()
	var addr string
	switch req.Channel {
	case outbox.ChannelEmail:
		addr = req.Email
	case outbox.ChannelSMS:
		addr = req.Phone
	case outbox.ChannelDiscordDM:
		addr = req.DiscordUserID
	}
	h := hex.EncodeToString(outbox.HashDestination(scope, req.Channel, addr))
	var lifted int64
	for i := range d.m.suppressions {
		s := &d.m.suppressions[i]
		if s.Scope != scope || s.Channel != req.Channel || s.LiftedAt != nil {
			continue
		}
		if req.Reason != "" && s.Reason != req.Reason {
			continue
		}
		if (req.UserID != "" && s.UserID == req.UserID) || (h != "" && s.DestinationHash == h) {
			t := now
			s.LiftedAt = &t
			lifted++
		}
	}
	return lifted, nil
}

type parityServerDeliverability struct{ d parityDeliverability }

func (s parityServerDeliverability) RecordDeliverabilityEvents(ctx context.Context, scope string, events []server.DeliverabilityEvent) (server.DeliverabilityIngestResult, error) {
	in := make([]client.DeliverabilityEvent, len(events))
	for i, ev := range events {
		in[i] = client.DeliverabilityEvent{
			Kind:          client.DeliverabilityEventKind(ev.Kind),
			Channel:       ev.Channel,
			UserID:        ev.UserID,
			Email:         ev.Email,
			Phone:         ev.Phone,
			DiscordUserID: ev.DiscordUserID,
			Source:        ev.Source,
			OccurredAt:    ev.OccurredAt,
		}
	}
	res, err := s.d.RecordDeliverabilityEvents(ctx, scope, in)
	return server.DeliverabilityIngestResult{
		Processed:  res.Processed,
		Suppressed: res.Suppressed,
		Lifted:     res.Lifted,
		Ignored:    res.Ignored,
	}, err
}

func (s parityServerDeliverability) ListSuppressions(ctx context.Context, scope string, opts outbox.ListSuppressionsOptions) ([]outbox.Suppression, error) {
	items, err := s.d.ListSuppressions(ctx, scope, client.ListSuppressionsOptions{
		Channel:       opts.Channel,
		UserID:        opts.UserID,
		Reason:        opts.Reason,
		IncludeLifted: opts.IncludeLifted,
		Limit:         opts.Limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]outbox.Suppression, len(items))
	for i, it := range items {
		out[i] = outbox.Suppression{
			ID:              it.ID,
			Scope:           it.Scope,
			Channel:         it.Channel,
			UserID:          it.UserID,
			DestinationHash: it.DestinationHash,
			Reason:          it.Reason,
			Source:          it.Source,
			CreatedAt:       it.CreatedAt,
			LiftedAt:        it.LiftedAt,
		}
	}
	return out, nil
}

func (s parityServerDeliverability) LiftSuppression(ctx context.Context, scope string, req server.LiftSuppressionRequest) (int64, error) {
	return s.d.LiftSuppression(ctx, scope, client.LiftSuppressionRequest{
		Channel:       req.Channel,
		UserID:        req.UserID,
		Email:         req.Email,
		Phone:         req.Phone,
		DiscordUserID: req.DiscordUserID,
		Reason:        req.Reason,
	})
}

func (m *parityMemoryStore) QuerySegments(_ context.Context, scope string, q profiles.SegmentQuery) (profiles.SegmentPage, error) {
	q, err := profiles.ValidateSegmentQuery(q)
	if err != nil {
		return profiles.SegmentPage{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var items []profiles.Profile
	for _, p := range m.profiles {
		if p.Scope != scope || p.ErasedAt != nil {
			continue
		}
		if q.BillingActive != nil && p.Billing.Active != *q.BillingActive {
			continue
		}
		if q.ConsentChannel == "proactive" && !p.Consent.ProactiveOutreach {
			continue
		}
		if q.ConsentChannel == "email" && !p.Consent.EmailMarketing {
			continue
		}
		if q.ConsentChannel == "sms" && !p.Consent.SMSMarketing {
			continue
		}
		if q.ConsentChannel == "discord_dm" && !p.Consent.DiscordDM {
			continue
		}
		traitMatch := true
		for tk, tv := range q.TraitsEquals {
			if p.Traits[tk] != tv {
				traitMatch = false
				break
			}
		}
		if !traitMatch {
			continue
		}
		items = append(items, p)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].UserID < items[j].UserID })
	if len(items) > q.Limit {
		items = items[:q.Limit]
	}
	if items == nil {
		items = []profiles.Profile{}
	}
	return profiles.SegmentPage{Items: items}, nil
}

func (m *parityMemoryStore) MergeProfiles(_ context.Context, scope, srcUID, tgtUID string) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sk, tk := scope+":"+srcUID, scope+":"+tgtUID
	if m.erased[tk] {
		return profiles.Profile{}, profiles.ErrErased
	}
	src, hasSrc := m.profiles[sk]
	tgt, hasTgt := m.profiles[tk]
	if hasSrc && src.MergedIntoUserID == tgtUID {
		return tgt, nil
	}
	now := m.now().UTC()
	out := tgt
	if !hasTgt {
		out = profiles.Profile{Scope: scope, UserID: tgtUID, CreatedAt: now}
	}
	mergedTraits := map[string]any{}
	for k, v := range src.Traits {
		mergedTraits[k] = v
	}
	for k, v := range tgt.Traits {
		mergedTraits[k] = v
	}
	if len(mergedTraits) > 0 {
		out.Traits = mergedTraits
	}
	if hasSrc && hasTgt {
		out.Consent.EmailMarketing = src.Consent.EmailMarketing && tgt.Consent.EmailMarketing
		out.Consent.SMSMarketing = src.Consent.SMSMarketing && tgt.Consent.SMSMarketing
		out.Consent.DiscordDM = src.Consent.DiscordDM && tgt.Consent.DiscordDM
		out.Consent.ProactiveOutreach = src.Consent.ProactiveOutreach && tgt.Consent.ProactiveOutreach
	} else if hasSrc {
		out.Consent = src.Consent
	}
	if out.Timezone == "" {
		out.Timezone = src.Timezone
	}
	out.UpdatedAt = now
	m.profiles[tk] = out
	m.erased[sk] = true
	m.profiles[sk] = profiles.Profile{
		Scope:            scope,
		UserID:           srcUID,
		MergedIntoUserID: tgtUID,
		ErasedAt:         &now,
		UpdatedAt:        now,
	}
	return out, nil
}

func (m *parityMemoryStore) Dispatch(_ context.Context, scope string, req outbox.DispatchRequest) (outbox.DispatchResult, error) {
	ch := strings.ToLower(strings.TrimSpace(req.Channel))
	if !outbox.ValidDispatchChannel(ch) {
		return outbox.DispatchResult{}, outbox.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.profiles[scope+":"+req.UserID]
	if !ok || p.ErasedAt != nil {
		return outbox.DispatchResult{Decision: outbox.DecisionSuppressed, Reason: profiles.ReasonNotOptedIn}, nil
	}
	cls := req.Classification
	if cls == "" {
		cls = outbox.ClassificationOutreach
	}
	if cls != outbox.ClassificationTransactional {
		if ch == outbox.ChannelInbox {
			if ok, reason := profiles.CanSendProactive(p, "", m.now().UTC(), 0, 0); !ok {
				return outbox.DispatchResult{Decision: outbox.DecisionSuppressed, Reason: reason}, nil
			}
		} else if ok, reason := profiles.CanSendChannel(p, ch, "", m.now().UTC(), 0, 0); !ok {
			return outbox.DispatchResult{Decision: outbox.DecisionSuppressed, Reason: reason}, nil
		}
	}
	for _, s := range m.suppressions {
		if s.Scope == scope && s.Channel == ch && s.UserID == req.UserID && s.LiftedAt == nil {
			if outbox.SuppressionBlocks(cls, false, s.Reason) {
				return outbox.DispatchResult{Decision: outbox.DecisionSuppressed, Reason: s.Reason}, nil
			}
		}
	}
	id := uuid.NewString()
	now := m.now().UTC()
	m.deliveries = append([]outbox.DeliverySummary{{
		ID:             id,
		Channel:        ch,
		Category:       req.Category,
		Classification: cls,
		Status:         outbox.StatusQueued,
		ExperimentKey:  req.ExperimentKey,
		CreatedAt:      now,
	}}, m.deliveries...)
	m.delivUsers[id] = scope + ":" + req.UserID
	return outbox.DispatchResult{
		Decision:      outbox.DecisionQueued,
		DeliveryID:    id,
		ExperimentKey: req.ExperimentKey,
	}, nil
}

func (m *parityMemoryStore) ListDeliverySummaries(_ context.Context, scope, userID string, limit int) ([]outbox.DeliverySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := scope + ":" + userID
	out := []outbox.DeliverySummary{}
	for _, d := range m.deliveries {
		if m.delivUsers[d.ID] == key {
			out = append(out, d)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (m *parityMemoryStore) IsSuppressedLedger(_ context.Context, scope, channel, classification string, sensitive bool, userID, _ string) (bool, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.suppressions {
		if s.Scope == scope && s.Channel == channel && s.UserID == userID && s.LiftedAt == nil {
			if outbox.SuppressionBlocks(classification, sensitive, s.Reason) {
				return true, s.Reason, nil
			}
		}
	}
	return false, "", nil
}

// paritySnapshot captures deterministic contract outputs from running
// runClientParitySuite so embedded and remote runs can be compared directly.
type paritySnapshot struct {
	ProfilePlan            string
	ProfileTimezone        string
	Backfilled             int64
	BehaviorCount          int
	EventPagedTotal        int
	EventPartialAccepted   int
	EventPartialRejIdx     []int
	EventAllRejErrored     bool
	EventAllRejCount       int
	CatalogPartialAccepted int
	CatalogPartialRejIdx   []int
	CatalogAllRejErrored   bool
	DeletePartialAccepted  int
	DeletePartialRejIdx    []int
	SummaryTotal           int64
	Rankings               []recommend.RankedItem
	RankingsAfterDel       []recommend.RankedItem
	Recommendations        []recommend.RankedItem
	SearchAnon             []recommend.RankedItem
	SearchAlice            []recommend.RankedItem
	SearchNoResults        []behavior.NoResultQuery
	SearchSummary          behavior.SearchAnalyticsSummary
	FeedbackText           string
	FeedbackHasMore        bool
	PollPagedTotal         int
	PollTotalVoters        int64
	PollClosed             bool
	Deliverability         client.DeliverabilityIngestResult
	ActiveSups             int
	LiftedCount            int64
	ErasedSups             int
	ErasedBehavior         int
	ErasedFeedback         string
	SegmentUserIDs         []string
	DispSupDecision        string
	DispSupReason          string
	DispQDecision          string
	CtxEmailSup            bool
	CtxDiscordElig         bool
	CtxDeliveryCount       int
	CtxRecCount            int
	MergedTimezone         string
	MergedSMSConsent       bool
	MergedLegacy           any
}

func runClientParitySuite(t *testing.T, c *client.Client, fixedNow time.Time) paritySnapshot {
	t.Helper()
	ctx := t.Context()

	if err := c.Live(ctx); err != nil {
		t.Fatalf("Live: %v", err)
	}
	if err := c.Ready(ctx); err != nil {
		t.Fatalf("Ready: %v", err)
	}

	// 1. UpsertProfile / GetProfile (including Timezone and DiscordDM consent).
	prof, err := c.UpsertProfile(ctx, client.ProfileUpsert{
		UserID:   parityAliceID,
		Traits:   map[string]any{"tier": "pro"},
		Billing:  &profiles.Billing{Status: "active", PlanKey: "pro_monthly", Active: true},
		Consent:  &profiles.Consent{EmailMarketing: true, DiscordDM: true, ProactiveOutreach: true},
		Timezone: "America/New_York",
	})
	if err != nil {
		t.Fatalf("UpsertProfile: %v", err)
	}
	if prof.UserID != parityAliceID || !prof.Billing.Active || prof.Traits["tier"] != "pro" || prof.Timezone != "America/New_York" || !prof.Consent.DiscordDM {
		t.Fatalf("unexpected upserted profile: %+v", prof)
	}
	gotProf, err := c.GetProfile(ctx, parityAliceID)
	if err != nil || gotProf.Billing.PlanKey != "pro_monthly" || gotProf.Timezone != "America/New_York" {
		t.Fatalf("GetProfile: %+v, err=%v", gotProf, err)
	}

	// 2. UpsertCatalogItems (including partial-failure and all-rejected parity).
	tOld := fixedNow.Add(-5 * 24 * time.Hour)
	tNew := fixedNow.Add(-1 * 24 * time.Hour)
	upRes, err := c.UpsertCatalogItems(ctx,
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_mecha_1",
			Title: "Mecha Dawn", Tags: []string{"mecha", "sci-fi"}, Creators: []string{"studio-x"},
			Language:    "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			Card:        map[string]any{"code": "mecha1"},
			PublishedAt: &tOld, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_mecha_2",
			Title: "Dragon Tales", Tags: []string{"mecha"}, Creators: []string{"studio-x"},
			Language:    "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			Card:        map[string]any{"code": "mecha2"},
			PublishedAt: &tNew, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_fantasy_1",
			Title: "Dragon Tales", Tags: []string{"fantasy"}, Creators: []string{"studio-f"},
			Language:    "en",
			Facets:      map[string][]string{"rating": {"mature"}},
			Card:        map[string]any{"code": "fantasy1"},
			PublishedAt: &tNew, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_temp",
			Title: "Temporary Item", Tags: []string{"temp"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_bad_no_title",
			Title: "", Active: true,
		},
	)
	if err != nil || upRes.Accepted != 4 || len(upRes.Rejected) != 1 || upRes.Rejected[0].Index != 4 {
		t.Fatalf("UpsertCatalogItems partial: %+v, err=%v", upRes, err)
	}
	allRejCat, allRejCatErr := c.UpsertCatalogItems(ctx, catalog.Item{ID: "", Title: ""})
	if allRejCatErr == nil || allRejCat.Accepted != 0 || len(allRejCat.Rejected) != 1 {
		t.Fatalf("UpsertCatalogItems all-rejected: res=%+v err=%v", allRejCat, allRejCatErr)
	}

	// 3. RecordEvent / RecordEvents / Identify / ListEvents / ProfileSummary.
	visTok := "parity_visitor_token_1234567890"
	rec1, err := c.RecordEvent(ctx, behavior.EventInput{
		Event:       behavior.KindContentFavorited,
		AnonymousID: visTok,
		Subject:     &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_mecha_1"},
		OccurredAt:  fixedNow.Add(-2 * time.Hour),
	})
	if err != nil || rec1.ID == "" {
		t.Fatalf("RecordEvent single: %+v, err=%v", rec1, err)
	}
	backfilled, err := c.Identify(ctx, visTok, parityAliceID)
	if err != nil || backfilled != 1 {
		t.Fatalf("Identify: backfilled=%d err=%v", backfilled, err)
	}
	rec2, err := c.RecordEvents(ctx,
		behavior.EventInput{
			Event: behavior.KindContentCompleted, UserID: parityAliceID,
			Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_mecha_1"},
			OccurredAt: fixedNow.Add(-1 * time.Hour),
		},
		behavior.EventInput{
			Event: behavior.KindContentFavorited, UserID: parityBobID,
			Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_fantasy_1"},
			OccurredAt: fixedNow.Add(-30 * time.Minute),
		},
		behavior.EventInput{
			Event: behavior.KindCheckoutCompleted, UserID: parityBobID,
			Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_fantasy_1"},
			OccurredAt: fixedNow.Add(-30 * time.Minute), // same timestamp to verify composite (occurred_at, id) cursor
		},
		behavior.EventInput{
			Event:       behavior.KindSearchPerformed,
			UserID:      parityBobID,
			RequestID:   "req_parity_hit",
			ResultCount: behavior.Int(2),
			Properties:  map[string]any{"query": "dragon"},
			OccurredAt:  fixedNow.Add(-12 * time.Minute),
		},
		behavior.EventInput{
			Event:      behavior.KindContentViewed,
			UserID:     parityBobID,
			ItemID:     "item_parity_click",
			RequestID:  "req_parity_hit",
			Position:   behavior.Int(2),
			OccurredAt: fixedNow.Add(-11 * time.Minute),
		},
		behavior.EventInput{
			Event:       behavior.KindSearchPerformed,
			UserID:      parityBobID,
			RequestID:   "req_parity_zero",
			ResultCount: behavior.Int(0),
			Properties:  map[string]any{"query": "Unmatched Query"},
			OccurredAt:  fixedNow.Add(-10 * time.Minute),
		},
	)
	if err != nil || rec2.Accepted != 6 || len(rec2.Events) != 6 || len(rec2.Rejected) != 0 {
		t.Fatalf("RecordEvents batch: %+v, err=%v", rec2, err)
	}
	// Partial-batch and all-rejected event parity.
	partialEvRes, err := c.RecordEvents(ctx,
		behavior.EventInput{Event: "page_viewed", UserID: parityBobID, OccurredAt: fixedNow.Add(-9 * time.Minute)},
		behavior.EventInput{Event: "INVALID EVENT", UserID: parityBobID},
	)
	if err != nil || partialEvRes.Accepted != 1 || len(partialEvRes.Rejected) != 1 || partialEvRes.Rejected[0].Index != 1 {
		t.Fatalf("RecordEvents partial: %+v, err=%v", partialEvRes, err)
	}
	allRejEv, allRejEvErr := c.RecordEvents(ctx, behavior.EventInput{Event: "INVALID EVENT"})
	if allRejEvErr == nil || allRejEv.Accepted != 0 || len(allRejEv.Rejected) != 1 {
		t.Fatalf("RecordEvents all-rejected: res=%+v err=%v", allRejEv, allRejEvErr)
	}

	behPage, err := c.ListEvents(ctx, behavior.ListEventsOptions{UserID: parityAliceID, Limit: 10})
	if err != nil || len(behPage.Items) != 2 || behPage.HasMore || behPage.NextCursor != "" {
		t.Fatalf("ListEvents Alice: %+v, err=%v", behPage, err)
	}
	// Walk Bob's events page-by-page with Limit=2 (including identical timestamps).
	var bobSeen []string
	var cur string
	for {
		pg, perr := c.ListEvents(ctx, behavior.ListEventsOptions{UserID: parityBobID, Limit: 2, Cursor: cur})
		if perr != nil {
			t.Fatalf("ListEvents Bob cursor=%q: %v", cur, perr)
		}
		for _, ev := range pg.Items {
			bobSeen = append(bobSeen, ev.ID)
		}
		if cur == "" && pg.HasMore {
			// Verify filter-mismatch cursor rejection parity.
			if _, merr := c.ListEvents(ctx, behavior.ListEventsOptions{UserID: parityAliceID, Limit: 2, Cursor: pg.NextCursor}); merr == nil {
				t.Fatalf("expected filter-mismatch cursor to fail")
			}
		}
		if !pg.HasMore {
			if pg.NextCursor != "" {
				t.Fatalf("expected empty next_cursor when has_more=false, got %q", pg.NextCursor)
			}
			break
		}
		if pg.NextCursor == "" {
			t.Fatalf("expected non-empty next_cursor when has_more=true")
		}
		cur = pg.NextCursor
	}
	if len(bobSeen) != 6 {
		t.Fatalf("expected 6 Bob events across cursor pages, got %d", len(bobSeen))
	}

	summary, err := c.ProfileSummary(ctx, parityAliceID, client.ProfileSummaryOptions{SubjectSystem: "contentkit"})
	if err != nil || summary.TotalEvents != 2 {
		t.Fatalf("ProfileSummary: %+v, err=%v", summary, err)
	}
	searchNoRes, err := c.SearchNoResults(ctx, behavior.SearchAnalyticsOptions{Limit: 10})
	if err != nil || len(searchNoRes) != 1 || searchNoRes[0].Query != "unmatched query" {
		t.Fatalf("SearchNoResults: %+v, err=%v", searchNoRes, err)
	}
	searchSummary, err := c.SearchAnalytics(ctx, behavior.SearchAnalyticsOptions{Limit: 10})
	if err != nil || searchSummary.TotalSearches != 2 || searchSummary.ZeroResultSearches != 1 || searchSummary.AttributedClicks != 1 {
		t.Fatalf("SearchAnalytics: %+v, err=%v", searchSummary, err)
	}
	eventUsage, err := c.EventUsage(ctx, behavior.EventUsageOptions{Limit: 10})
	if err != nil || eventUsage.TotalEvents == 0 || eventUsage.UniqueSubjects == 0 {
		t.Fatalf("EventUsage: %+v, err=%v", eventUsage, err)
	}

	// 4. Rankings (g_fantasy_1 has checkout_completed+favorited = 8.0 > g_mecha_1 = 5.0).
	rankings, err := c.Rankings(ctx, recommend.RankingsQuery{
		System: "contentkit",
		Type:   "gallery",
		Window: 7 * 24 * time.Hour,
		Limit:  10,
	})
	if err != nil || len(rankings.Items) != 4 || rankings.RequestID == "" {
		t.Fatalf("Rankings: %+v, err=%v", rankings, err)
	}
	if rankings.Items[0].ID != "g_fantasy_1" || rankings.Items[1].ID != "g_mecha_1" {
		t.Fatalf("unexpected ranking order: %+v", rankings.Items)
	}

	// DeleteCatalogItems removes g_temp from future rankings (with partial-failure parity).
	delRes, err := c.DeleteCatalogItems(ctx,
		catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: "g_temp"},
		catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: ""},
	)
	if err != nil || delRes.Accepted != 1 || len(delRes.Rejected) != 1 || delRes.Rejected[0].Index != 1 {
		t.Fatalf("DeleteCatalogItems partial: %+v, err=%v", delRes, err)
	}
	rankingsAfterDel, err := c.Rankings(ctx, recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10})
	if err != nil || len(rankingsAfterDel.Items) != 3 {
		t.Fatalf("Rankings after delete: %+v, err=%v", rankingsAfterDel, err)
	}
	if rankingsAfterDel.Items[0].Card["code"] != "fantasy1" {
		t.Fatalf("expected Card payload on RankedItem: %+v", rankingsAfterDel.Items[0])
	}

	// Filter parity on Rankings + immediate single-item DeleteCatalogItem & UnpublishCatalogItems/UnpublishCatalogItem.
	filteredRankings, err := c.Rankings(ctx, recommend.RankingsQuery{
		System: "contentkit",
		Type:   "gallery",
		Filter: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
		Limit:  10,
	})
	if err != nil || len(filteredRankings.Items) != 2 {
		t.Fatalf("Rankings with Filter: %+v, err=%v", filteredRankings, err)
	}

	if _, err := c.UpsertCatalogItems(ctx,
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_unpub_batch", Title: "Unpub Batch", Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_unpub_single", Title: "Unpub Single", Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_del_single", Title: "Del Single", Active: true},
	); err != nil {
		t.Fatalf("UpsertCatalogItems lifecycle items: %v", err)
	}
	unpubRes, err := c.UnpublishCatalogItems(ctx,
		catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: "g_unpub_batch"},
		catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: ""},
	)
	if err != nil || unpubRes.Accepted != 1 || len(unpubRes.Rejected) != 1 || unpubRes.Rejected[0].Index != 1 {
		t.Fatalf("UnpublishCatalogItems partial: %+v, err=%v", unpubRes, err)
	}
	if err := c.UnpublishCatalogItem(ctx, catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: "g_unpub_single"}); err != nil {
		t.Fatalf("UnpublishCatalogItem: %v", err)
	}
	if err := c.DeleteCatalogItem(ctx, catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: "g_del_single"}); err != nil {
		t.Fatalf("DeleteCatalogItem: %v", err)
	}
	rankingsAfterLifecycle, err := c.Rankings(ctx, recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10})
	if err != nil || len(rankingsAfterLifecycle.Items) != 3 {
		t.Fatalf("Rankings after unpublish/delete lifecycle = %+v, err=%v", rankingsAfterLifecycle, err)
	}

	// 5. Recommend for Alice (tag+creator affinity boosts g_mecha_2, ExcludeSeen drops g_mecha_1).
	recs, err := c.Recommend(ctx, recommend.RecommendQuery{
		UserID:      parityAliceID,
		System:      "contentkit",
		Type:        "gallery",
		ExcludeSeen: true,
		Limit:       10,
	})
	if err != nil || len(recs.Items) != 2 || recs.RequestID == "" {
		t.Fatalf("Recommend: %+v, err=%v", recs, err)
	}
	if recs.Items[0].ID != "g_mecha_2" || recs.Items[0].Reason != "creator_affinity" {
		t.Fatalf("unexpected top recommendation for Alice: %+v", recs.Items)
	}

	// 6. Search (anon vs personalized for Alice).
	searchAnon, err := c.Search(ctx, recommend.SearchQuery{Query: "dragon", Limit: 10})
	if err != nil || len(searchAnon.Items) != 2 || searchAnon.Items[0].ID != "g_fantasy_1" {
		t.Fatalf("Search anon: %+v, err=%v", searchAnon, err)
	}
	searchAlice, err := c.Search(ctx, recommend.SearchQuery{Query: "dragon", UserID: parityAliceID, Limit: 10})
	if err != nil || len(searchAlice.Items) != 2 || searchAlice.Items[0].ID != "g_mecha_2" || searchAlice.RequestID == "" {
		t.Fatalf("Search Alice: %+v, err=%v", searchAlice, err)
	}

	// 7. RecordFeedback / ListFeedback.
	fb, err := c.RecordFeedback(ctx, feedback.Input{
		CustomerID: parityAliceID,
		Prompt:     "cancellation",
		Text:       "Great content, taking a break",
	})
	if err != nil || fb.Text != "Great content, taking a break" {
		t.Fatalf("RecordFeedback: %+v, err=%v", fb, err)
	}
	fbPage, err := c.ListFeedback(ctx, feedback.ListOptions{CustomerID: parityAliceID, Prompt: "cancellation"})
	if err != nil || len(fbPage.Answers) != 1 || fbPage.HasMore {
		t.Fatalf("ListFeedback: %+v, err=%v", fbPage, err)
	}

	// 8. Polls create / list (with cursor pagination) / get / vote / close.
	q, err := c.CreatePoll(ctx, polls.CreateQuestionInput{
		Question: "Favorite genre?",
		LiveAt:   fixedNow.Add(-2 * time.Minute),
		Options:  []polls.OptionInput{{Label: "Mecha"}, {Label: "Fantasy"}},
	})
	if err != nil || len(q.Options) != 2 {
		t.Fatalf("CreatePoll 1: %+v, err=%v", q, err)
	}
	q2, err := c.CreatePoll(ctx, polls.CreateQuestionInput{
		Question: "Favorite pacing?",
		LiveAt:   fixedNow.Add(-1 * time.Minute),
		Options:  []polls.OptionInput{{Label: "Fast"}, {Label: "Slow"}},
	})
	if err != nil || len(q2.Options) != 2 {
		t.Fatalf("CreatePoll 2: %+v, err=%v", q2, err)
	}
	pollPage1, err := c.ListPolls(ctx, polls.ViewerRef{UserID: parityAliceID}, client.WithPollLimit(1))
	if err != nil || len(pollPage1.Items) != 1 || !pollPage1.HasMore || pollPage1.NextCursor == "" {
		t.Fatalf("ListPolls page 1: %+v, err=%v", pollPage1, err)
	}
	pollPage2, err := c.ListPolls(ctx, polls.ViewerRef{UserID: parityAliceID}, client.WithPollLimit(1), client.WithPollCursor(pollPage1.NextCursor))
	if err != nil || len(pollPage2.Items) != 1 || pollPage2.HasMore || pollPage2.NextCursor != "" {
		t.Fatalf("ListPolls page 2: %+v, err=%v", pollPage2, err)
	}
	if pollPage1.Items[0].ID == pollPage2.Items[0].ID {
		t.Fatalf("ListPolls pagination duplicated poll %s", pollPage1.Items[0].ID)
	}
	loadedPoll, err := c.GetPoll(ctx, q.ID, polls.ViewerRef{UserID: parityAliceID})
	if err != nil || loadedPoll.ID != q.ID {
		t.Fatalf("GetPoll: %+v, err=%v", loadedPoll, err)
	}
	votedPoll, err := c.VotePoll(ctx, q.ID, []string{q.Options[0].ID}, polls.ViewerRef{UserID: parityAliceID})
	if err != nil || votedPoll.TotalVoters != 1 {
		t.Fatalf("VotePoll: %+v, err=%v", votedPoll, err)
	}
	closedPoll, err := c.ClosePoll(ctx, q.ID)
	if err != nil || closedPoll.IsActive {
		t.Fatalf("ClosePoll: %+v, err=%v", closedPoll, err)
	}

	// 8b. Deliverability events + suppressions list/lift.
	delivRes, err := c.RecordDeliverabilityEvents(ctx,
		client.DeliverabilityEvent{
			Kind:   client.DeliverabilityHardBounce,
			UserID: parityAliceID,
			Email:  "alice@example.com",
			Source: "parity_test",
		},
		client.DeliverabilityEvent{
			Kind:          client.DeliverabilityDiscordDMClosed,
			UserID:        parityAliceID,
			DiscordUserID: "123456789012345678",
			Source:        "parity_test",
		},
		client.DeliverabilityEvent{
			Kind:  client.DeliverabilitySoftBounce,
			Email: "alice@example.com",
		},
	)
	if err != nil || delivRes.Suppressed != 2 || delivRes.Ignored != 1 {
		t.Fatalf("RecordDeliverabilityEvents: %+v, err=%v", delivRes, err)
	}
	activeSups, err := c.ListSuppressions(ctx, client.ListSuppressionsOptions{UserID: parityAliceID})
	if err != nil || len(activeSups) != 2 {
		t.Fatalf("ListSuppressions: %+v, err=%v", activeSups, err)
	}
	liftedCount, err := c.LiftSuppression(ctx, client.LiftSuppressionRequest{
		Channel: "discord_dm",
		UserID:  parityAliceID,
		Reason:  "discord_dm_closed",
	})
	if err != nil || liftedCount != 1 {
		t.Fatalf("LiftSuppression: lifted=%d, err=%v", liftedCount, err)
	}

	// 8c. QuerySegments.
	activeTrue := true
	segPage, err := c.QuerySegments(ctx, profiles.SegmentQuery{
		BillingActive:  &activeTrue,
		ConsentChannel: "proactive",
		TraitsEquals:   map[string]any{"tier": "pro"},
		Limit:          10,
	})
	if err != nil || len(segPage.Items) != 1 || segPage.Items[0].UserID != parityAliceID {
		t.Fatalf("QuerySegments: %+v, err=%v", segPage, err)
	}
	segIDs := make([]string, len(segPage.Items))
	for i, p := range segPage.Items {
		segIDs[i] = p.UserID
	}

	// Re-opt Alice into email + discord_dm + proactive consent after the
	// deliverability test above; hard_bounce on email remains active (only
	// unsubscribe is lifted by re-consenting) while discord_dm is now eligible.
	if _, err := c.UpsertProfile(ctx, client.ProfileUpsert{
		UserID: parityAliceID,
		Consent: &profiles.Consent{
			EmailMarketing:    true,
			DiscordDM:         true,
			ProactiveOutreach: true,
		},
	}); err != nil {
		t.Fatalf("UpsertProfile re-consent Alice: %v", err)
	}

	// 8d. DispatchOutreach (suppressed email vs queued discord_dm).
	dispSup, err := c.DispatchOutreach(ctx, client.DispatchOutreachRequest{
		ID:             "parity-sup-email",
		UserID:         parityAliceID,
		Channel:        client.ChannelEmail,
		Category:       "outreach.checkin",
		Classification: outbox.ClassificationOutreach,
		Destination:    "alice@example.com",
		Title:          "Checkin",
		Body:           "Hello",
	})
	if err != nil || dispSup.Decision != client.DecisionSuppressed || dispSup.Reason != outbox.ReasonHardBounce {
		t.Fatalf("DispatchOutreach suppressed email: %+v, err=%v", dispSup, err)
	}
	dispQueued, err := c.DispatchOutreach(ctx, client.DispatchOutreachRequest{
		ID:             "parity-queued-dm",
		UserID:         parityAliceID,
		Channel:        client.ChannelDiscordDM,
		Category:       "outreach.checkin",
		Classification: outbox.ClassificationOutreach,
		Destination:    "123456789012345678",
		Title:          "Checkin",
		Body:           "Hello",
	})
	if err != nil || dispQueued.Decision != client.DecisionQueued {
		t.Fatalf("DispatchOutreach queued discord_dm: %+v, err=%v", dispQueued, err)
	}

	// 8e. GetOutreachContext (zero-PII bundle).
	ctxBundle, err := c.GetOutreachContext(ctx, parityAliceID, client.OutreachContextOptions{
		RecommendationsLimit:  5,
		RecentEventsLimit:     5,
		RecentDeliveriesLimit: 5,
	})
	if err != nil || ctxBundle.Profile.UserID != parityAliceID || len(ctxBundle.RecentDeliveries) != 1 {
		t.Fatalf("GetOutreachContext: %+v, err=%v", ctxBundle, err)
	}

	// 8f. MergeProfiles (Charlie -> Bob; stricter opt-out wins, timezone fallback, idempotent retry).
	if _, err := c.UpsertProfile(ctx, client.ProfileUpsert{
		UserID:   parityCharlieID,
		Traits:   map[string]any{"legacy": "yes"},
		Timezone: "Europe/London",
		Consent: &profiles.Consent{
			EmailMarketing:    true,
			SMSMarketing:      false,
			DiscordDM:         true,
			ProactiveOutreach: true,
		},
	}); err != nil {
		t.Fatalf("UpsertProfile Charlie: %v", err)
	}
	if _, err := c.UpsertProfile(ctx, client.ProfileUpsert{
		UserID: parityBobID,
		Traits: map[string]any{"main": "yes"},
		Consent: &profiles.Consent{
			EmailMarketing:    true,
			SMSMarketing:      true,
			DiscordDM:         true,
			ProactiveOutreach: true,
		},
	}); err != nil {
		t.Fatalf("UpsertProfile Bob: %v", err)
	}
	mergedBob, err := c.MergeProfiles(ctx, parityCharlieID, parityBobID)
	if err != nil || mergedBob.UserID != parityBobID || mergedBob.Timezone != "Europe/London" || mergedBob.Consent.SMSMarketing {
		t.Fatalf("MergeProfiles: %+v, err=%v", mergedBob, err)
	}
	mergedBobRetry, err := c.MergeProfiles(ctx, parityCharlieID, parityBobID)
	if err != nil || mergedBobRetry.UserID != parityBobID {
		t.Fatalf("MergeProfiles idempotent retry: %+v, err=%v", mergedBobRetry, err)
	}

	// 9. EraseUser verified across profiles, suppressions, behavior, and feedback.
	if err := c.EraseUser(ctx, parityAliceID,
		client.WithEraseEmail("alice@example.com"),
		client.WithEraseDiscordUserID("123456789012345678"),
	); err != nil {
		t.Fatalf("EraseUser: %v", err)
	}
	erasedProf, err := c.GetProfile(ctx, parityAliceID)
	if err != nil || erasedProf.ErasedAt == nil || len(erasedProf.Traits) != 0 || erasedProf.Billing.Active || erasedProf.Timezone != "" {
		t.Fatalf("profile not properly erased: %+v, err=%v", erasedProf, err)
	}
	erasedSups, err := c.ListSuppressions(ctx, client.ListSuppressionsOptions{UserID: parityAliceID, IncludeLifted: true})
	if err != nil || len(erasedSups) != 0 {
		t.Fatalf("expected 0 suppressions after erasure, got %+v, err=%v", erasedSups, err)
	}
	erasedBeh, err := c.ListEvents(ctx, behavior.ListEventsOptions{UserID: parityAliceID, Limit: 10})
	if err != nil || len(erasedBeh.Items) != 0 {
		t.Fatalf("expected 0 behavior events after erasure, got %+v, err=%v", erasedBeh, err)
	}
	erasedFB, err := c.ListFeedback(ctx, feedback.ListOptions{CustomerID: parityAliceID})
	if err != nil || len(erasedFB.Answers) != 1 || erasedFB.Answers[0].Text != "" || erasedFB.Answers[0].ErasedAt == nil {
		t.Fatalf("feedback not properly erased: %+v, err=%v", erasedFB, err)
	}

	rejIndices := func(rejs []client.BatchRejection) []int {
		out := make([]int, len(rejs))
		for i, r := range rejs {
			out[i] = r.Index
		}
		return out
	}

	return paritySnapshot{
		ProfilePlan:            gotProf.Billing.PlanKey,
		ProfileTimezone:        gotProf.Timezone,
		Backfilled:             backfilled,
		BehaviorCount:          len(behPage.Items),
		EventPagedTotal:        len(bobSeen),
		EventPartialAccepted:   partialEvRes.Accepted,
		EventPartialRejIdx:     rejIndices(partialEvRes.Rejected),
		EventAllRejErrored:     allRejEvErr != nil,
		EventAllRejCount:       len(allRejEv.Rejected),
		CatalogPartialAccepted: upRes.Accepted,
		CatalogPartialRejIdx:   rejIndices(upRes.Rejected),
		CatalogAllRejErrored:   allRejCatErr != nil,
		DeletePartialAccepted:  delRes.Accepted,
		DeletePartialRejIdx:    rejIndices(delRes.Rejected),
		SummaryTotal:           summary.TotalEvents,
		Rankings:               rankings.Items,
		RankingsAfterDel:       rankingsAfterDel.Items,
		Recommendations:        recs.Items,
		SearchAnon:             searchAnon.Items,
		SearchAlice:            searchAlice.Items,
		SearchNoResults:        searchNoRes,
		SearchSummary:          searchSummary,
		FeedbackText:           fbPage.Answers[0].Text,
		FeedbackHasMore:        fbPage.HasMore,
		PollPagedTotal:         len(pollPage1.Items) + len(pollPage2.Items),
		PollTotalVoters:        votedPoll.TotalVoters,
		PollClosed:             !closedPoll.IsActive,
		Deliverability:         delivRes,
		ActiveSups:             len(activeSups),
		LiftedCount:            liftedCount,
		ErasedSups:             len(erasedSups),
		ErasedBehavior:         len(erasedBeh.Items),
		ErasedFeedback:         erasedFB.Answers[0].Text,
		SegmentUserIDs:         segIDs,
		DispSupDecision:        dispSup.Decision,
		DispSupReason:          dispSup.Reason,
		DispQDecision:          dispQueued.Decision,
		CtxEmailSup:            ctxBundle.Eligibility["email"].Suppressed,
		CtxDiscordElig:         ctxBundle.Eligibility["discord_dm"].Eligible,
		CtxDeliveryCount:       len(ctxBundle.RecentDeliveries),
		CtxRecCount:            len(ctxBundle.Recommendations),
		MergedTimezone:         mergedBob.Timezone,
		MergedSMSConsent:       mergedBob.Consent.SMSMarketing,
		MergedLegacy:           mergedBob.Traits["legacy"],
	}
}

func TestEmbeddedVsRemoteParity(t *testing.T) {
	fixedNow := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return fixedNow }

	var embeddedSnap, remoteSnap paritySnapshot

	t.Run("embedded", func(t *testing.T) {
		store := newParityMemoryStore(nowFn)
		pl := parityPolls{m: store}
		eng, err := embedded.NewWithStores(embedded.Stores{
			Profiles:       store,
			Behavior:       store,
			Catalog:        parityCatalog{m: store},
			Feedback:       parityFeedback{m: store},
			Polls:          pl,
			PollsAdmin:     pl,
			Deliverability: parityDeliverability{m: store},
			Outreach:       store,
			ProfileMerger:  store,
		}, embedded.WithNow(nowFn))
		if err != nil {
			t.Fatalf("embedded.NewWithStores: %v", err)
		}
		if err := eng.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() {
			if err := eng.Close(t.Context()); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		c := eng.Scope(parityScope)
		embeddedSnap = runClientParitySuite(t, c, fixedNow)
	})

	t.Run("remote", func(t *testing.T) {
		store := newParityMemoryStore(nowFn)
		pl := parityPolls{m: store}
		srv, err := server.New(server.Config{
			Keys: []server.APIKey{
				{Scope: parityScope, Secret: paritySvcKey, Role: server.RoleService, Name: "parity"},
			},
			Profiles:       store,
			Behavior:       store,
			Catalog:        parityCatalog{m: store},
			Feedback:       parityFeedback{m: store},
			Polls:          pl,
			PollsAdmin:     pl,
			Deliverability: parityServerDeliverability{d: parityDeliverability{m: store}},
			Outreach:       store,
			ProfileMerger:  store,
			Now:            nowFn,
		})
		if err != nil {
			t.Fatalf("server.New: %v", err)
		}
		ts := httptest.NewServer(srv)
		defer ts.Close()

		c, err := client.New(client.Config{
			BaseURL:       ts.URL,
			APIKey:        paritySvcKey,
			ExpectedScope: parityScope,
		})
		if err != nil {
			t.Fatalf("client.New: %v", err)
		}
		remoteSnap = runClientParitySuite(t, c, fixedNow)
	})

	if !reflect.DeepEqual(embeddedSnap, remoteSnap) {
		t.Fatalf("embedded vs remote parity divergence:\nembedded: %+v\nremote:   %+v", embeddedSnap, remoteSnap)
	}
}

type mockActivityRecorder struct {
	mu      sync.Mutex
	rows    map[string][]activity.Row
	erased  map[string][]uuid.UUID
	deltas  map[string][]activity.ReadingStateDelta
	started int
	closed  int
}

func newMockActivityRecorder() *mockActivityRecorder {
	return &mockActivityRecorder{
		rows:   map[string][]activity.Row{},
		erased: map[string][]uuid.UUID{},
		deltas: map[string][]activity.ReadingStateDelta{},
	}
}

func (m *mockActivityRecorder) Add(scope string, rows ...activity.Row) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rows[scope] = append(m.rows[scope], rows...)
}
func (m *mockActivityRecorder) Flush(context.Context) error { return nil }
func (m *mockActivityRecorder) Start() {
	m.mu.Lock()
	m.started++
	m.mu.Unlock()
}
func (m *mockActivityRecorder) Close(context.Context) error {
	m.mu.Lock()
	m.closed++
	m.mu.Unlock()
	return nil
}
func (m *mockActivityRecorder) Erase(_ context.Context, scope string, subjects []uuid.UUID, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.erased[scope] = append(m.erased[scope], subjects...)
	return nil
}
func (m *mockActivityRecorder) DeleteErased(context.Context, string, time.Time) (time.Time, error) {
	return time.Time{}, nil
}
func (m *mockActivityRecorder) ApplyReadingStates(_ context.Context, scope string, deltas []activity.ReadingStateDelta) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deltas[scope] = append(m.deltas[scope], deltas...)
	return nil
}

func TestActivityRoutingSearchFacetsAndErasureParity(t *testing.T) {
	fixedNow := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return fixedNow }
	const (
		galFreeID      = "11111111-1111-4111-8111-111111111111"
		galSupporterID = "22222222-2222-4222-8222-222222222222"
		galVIPID       = "33333333-3333-4333-8333-333333333333"
		anonTok        = "vis_activity_parity_0123456789abcdef"
	)

	runSuite := func(t *testing.T, c *client.Client, store *parityMemoryStore, act *mockActivityRecorder, flushRS func(context.Context) error) {
		t.Helper()
		ctx := t.Context()

		// 1. Upsert catalog items with Algolia-style facets.
		if _, err := c.UpsertCatalogItems(ctx,
			catalog.Item{
				System: "contentkit", Type: "gallery", ID: galFreeID, Title: "Starlight Free",
				Tags: []string{"sci-fi"}, Creators: []string{"rin"}, Language: "en", Active: true,
			},
			catalog.Item{
				System: "contentkit", Type: "gallery", ID: galSupporterID, Title: "Starlight Supporter",
				Tags: []string{"sci-fi"}, Creators: []string{"rin"}, Language: "en",
				AccessTiers: []string{"supporter", "vip"}, BlockedCountries: []string{"JP"}, Active: true,
			},
			catalog.Item{
				System: "contentkit", Type: "gallery", ID: galVIPID, Title: "Starlight VIP",
				Tags: []string{"sci-fi"}, Creators: []string{"nova"}, Language: "en",
				AccessTiers: []string{"vip"}, Active: true,
			},
		); err != nil {
			t.Fatalf("UpsertCatalogItems: %v", err)
		}

		// 2. Verify Algolia-style facets over Rankings, Recommend, and Search.
		rk, err := c.Rankings(ctx, recommend.RankingsQuery{
			Language:           "en",
			AllowedAccessTiers: []string{"supporter"},
			Country:            "US",
			Creators:           []string{"rin"},
			ExcludeIDs:         []string{galFreeID},
		})
		if err != nil || len(rk.Items) != 1 || rk.Items[0].ID != galSupporterID {
			t.Fatalf("Rankings facets = %+v, err=%v", rk.Items, err)
		}

		sr, err := c.Search(ctx, recommend.SearchQuery{
			Query:              "starlight",
			UserID:             parityAliceID,
			Surface:            "search_page",
			Language:           "en",
			AllowedAccessTiers: []string{"supporter"},
			Country:            "JP",
		})
		if err != nil || len(sr.Items) != 1 || sr.Items[0].ID != galFreeID {
			t.Fatalf("Search facets = %+v, err=%v", sr.Items, err)
		}

		// Verify Search automatically logged ActionSearch to ActivityWriter.
		act.mu.Lock()
		searchLogged := false
		for _, r := range act.rows[parityScope] {
			if r.Action == activity.ActionSearch && r.Query == "starlight" && r.Surface == "search_page" &&
				r.Language == "en" && len(r.Results) == 1 && r.Results[0] == uuid.MustParse(galFreeID) &&
				r.RequestID == uuid.MustParse(sr.RequestID) {
				searchLogged = true
			}
		}
		act.mu.Unlock()
		if !searchLogged {
			t.Fatalf("Search did not log expected ActionSearch row: %+v", act.rows[parityScope])
		}

		// 3. Record mixed batch: content_viewed + content_progress route to
		// ActivityWriter + ReadingStateExtractor with ZERO Postgres behavior_events,
		// while cta_clicked + checkout_paid still persist to behavior_events!
		res, err := c.RecordEvents(ctx,
			behavior.EventInput{
				Event:   behavior.KindContentViewed,
				UserID:  parityAliceID,
				Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: galFreeID},
				Surface: "home",
			},
			behavior.EventInput{
				Event:      behavior.KindContentProgress,
				UserID:     parityAliceID,
				Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: galFreeID},
				Properties: map[string]any{"furthest": 10, "current": 10, "length": 10, "unit": "page"},
			},
			behavior.EventInput{
				Event:   behavior.KindCTAClicked,
				UserID:  parityAliceID,
				Surface: "banner",
			},
			behavior.EventInput{
				Event:  behavior.KindCheckoutPaid,
				UserID: parityAliceID,
			},
		)
		if err != nil || res.Accepted != 4 || len(res.Events) != 4 {
			t.Fatalf("RecordEvents mixed batch = %+v, err=%v", res, err)
		}

		// Unified ClickHouse routing (#42): ALL 4 events (content_viewed,
		// content_progress, cta_clicked, checkout_paid) route to ActivityWriter
		// with ZERO Postgres behavior_events writes!
		store.mu.Lock()
		pgCount := len(store.behavior)
		store.mu.Unlock()
		if pgCount != 0 {
			t.Fatalf("Postgres behavior_events count = %d, want 0 when ActivityWriter is attached", pgCount)
		}
		act.mu.Lock()
		var actEvents []string
		for _, r := range act.rows[parityScope] {
			if r.Event != "" {
				actEvents = append(actEvents, r.Event)
			}
		}
		act.mu.Unlock()
		for _, wantEv := range []string{"content_viewed", "content_progress", "cta_clicked", "checkout_paid"} {
			if !slices.Contains(actEvents, wantEv) {
				t.Fatalf("ActivityWriter missing %q; got %v", wantEv, actEvents)
			}
		}

		// Flush ReadingStateExtractor and verify collapsed Complete delta for galFreeID.
		if err := flushRS(ctx); err != nil {
			t.Fatalf("flushRS: %v", err)
		}
		act.mu.Lock()
		deltas := append([]activity.ReadingStateDelta(nil), act.deltas[parityScope]...)
		act.mu.Unlock()
		if len(deltas) != 1 || deltas[0].ContentID != uuid.MustParse(galFreeID) || deltas[0].Outcome != activity.OutcomeComplete {
			t.Fatalf("ReadingState deltas = %+v, want 1 Complete delta for galFreeID", deltas)
		}

		// 4. Identify anonymous visitor, then EraseUser -> ActivityEraser receives BOTH
		// account UUID and hashed anonymous visitor UUID!
		if _, err := c.Identify(ctx, anonTok, parityAliceID); err != nil {
			t.Fatalf("Identify: %v", err)
		}
		if err := c.EraseUser(ctx, parityAliceID); err != nil {
			t.Fatalf("EraseUser: %v", err)
		}
		wantAcct := activity.SubjectUUID(parityScope, parityAliceID, nil)
		wantAnon := activity.SubjectUUID(parityScope, "", behavior.HashVisitor(parityScope, anonTok))
		act.mu.Lock()
		erased := append([]uuid.UUID(nil), act.erased[parityScope]...)
		act.mu.Unlock()
		if !slices.Contains(erased, wantAcct) || !slices.Contains(erased, wantAnon) {
			t.Fatalf("ActivityEraser.Erase subjects = %v, want both acct=%s and anon=%s", erased, wantAcct, wantAnon)
		}
	}

	t.Run("embedded", func(t *testing.T) {
		store := newParityMemoryStore(nowFn)
		act := newMockActivityRecorder()
		eng, err := embedded.NewWithStores(embedded.Stores{
			Profiles:         store,
			Behavior:         store,
			Catalog:          parityCatalog{m: store},
			ActivityWriter:   act,
			ActivityEraser:   act,
			ReadingStateSink: act,
		}, embedded.WithNow(nowFn))
		if err != nil {
			t.Fatalf("embedded.NewWithStores: %v", err)
		}
		if err := eng.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		runSuite(t, eng.Scope(parityScope), store, act, func(ctx context.Context) error {
			return eng.ReadingState().Flush(ctx)
		})
		if err := eng.Close(t.Context()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if act.started != 1 || act.closed != 1 {
			t.Fatalf("ActivityWriter lifecycle started=%d closed=%d, want 1/1", act.started, act.closed)
		}
	})

	t.Run("remote", func(t *testing.T) {
		store := newParityMemoryStore(nowFn)
		act := newMockActivityRecorder()
		srv, err := server.New(server.Config{
			Keys: []server.APIKey{
				{Scope: parityScope, Secret: paritySvcKey, Role: server.RoleService, Name: "act"},
			},
			Profiles:         store,
			Behavior:         store,
			Catalog:          parityCatalog{m: store},
			ActivityWriter:   act,
			ActivityEraser:   act,
			ReadingStateSink: act,
			Now:              nowFn,
		})
		if err != nil {
			t.Fatalf("server.New: %v", err)
		}
		srv.Start()
		ts := httptest.NewServer(srv)
		defer ts.Close()

		c, err := client.New(client.Config{
			BaseURL:       ts.URL,
			APIKey:        paritySvcKey,
			ExpectedScope: parityScope,
		})
		if err != nil {
			t.Fatalf("client.New: %v", err)
		}
		runSuite(t, c, store, act, func(ctx context.Context) error {
			return srv.ReadingState().Flush(ctx)
		})
		if err := srv.Close(t.Context()); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
		if act.started != 1 || act.closed != 1 {
			t.Fatalf("ActivityWriter lifecycle started=%d closed=%d, want 1/1", act.started, act.closed)
		}
	})
}

func TestEmbeddedDiscoveryHandlerParity(t *testing.T) {
	now := time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	qtKey := querytoken.SigningKey{Scope: parityScope, Secret: []byte("embedded-discovery-handler-secret-12345")}
	signer, err := querytoken.NewSigner(qtKey)
	if err != nil {
		t.Fatal(err)
	}
	signer.WithNow(nowFn)
	verifier, err := querytoken.NewVerifier(qtKey)
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(nowFn)

	store := newParityMemoryStore(nowFn)
	act := newMockActivityRecorder()
	eng, err := embedded.NewWithStores(embedded.Stores{
		Profiles:       store,
		Behavior:       store,
		Catalog:        parityCatalog{m: store},
		ActivityWriter: act,
	}, embedded.WithNow(nowFn))
	if err != nil {
		t.Fatalf("embedded.NewWithStores: %v", err)
	}

	ui := eng.Scope(parityScope)
	if _, err := ui.UpsertCatalogItems(t.Context(),
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "e_safe", Title: "Aurora Safe",
			Facets: map[string][]string{"rating": {"all_ages"}}, Card: map[string]any{"k": "safe"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "e_hidden", Title: "Aurora Hidden",
			Facets: map[string][]string{"rating": {"all_ages"}}, Card: map[string]any{"k": "hidden"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "e_r18", Title: "Aurora Mature",
			Facets: map[string][]string{"rating": {"r18"}}, Card: map[string]any{"k": "r18"}, Active: true,
		},
	); err != nil {
		t.Fatal(err)
	}
	// Seed hide event directly in behavior store so baseline excludes e_hidden.
	if _, err := store.Record(t.Context(), behavior.EventInput{
		Scope: parityScope, Event: behavior.KindContentHidden, UserID: parityAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "e_hidden"},
		Value:   behavior.Float64(1), OccurredAt: now.Add(-10 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("/api/v1/intelligence/", http.StripPrefix("/api/v1/intelligence", eng.DiscoveryHandler(verifier)))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	tok, err := signer.Sign(querytoken.Claims{
		UserID:        parityAliceID,
		ForcedFilters: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	post := func(path string, bearer string, headers map[string]string, body any) *http.Response {
		t.Helper()
		raw, _ := json.Marshal(body)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// Both /search and /v1/search work when mounted at /api/v1/intelligence/.
	for _, path := range []string{"/api/v1/intelligence/search", "/api/v1/intelligence/v1/search"} {
		resp := post(path, tok, map[string]string{client.HeaderExpectedScope: parityScope}, map[string]any{
			"query":          "Aurora",
			"exclude_hidden": true,
			"filter": map[string]any{
				"or": []map[string]any{
					{"facet_eq": map[string]any{"key": "rating", "value": "r18"}},
					{"facet_eq": map[string]any{"key": "rating", "value": "all_ages"}},
				},
			},
		})
		var res recommend.SearchResult
		_ = json.NewDecoder(resp.Body).Decode(&res)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get(client.HeaderBoundScope) != parityScope {
			t.Fatalf("POST %s = %d bound=%q", path, resp.StatusCode, resp.Header.Get(client.HeaderBoundScope))
		}
		if len(res.Items) != 1 || res.Items[0].ID != "e_safe" || res.Items[0].Card["k"] != "safe" {
			t.Fatalf("POST %s items = %+v, want [e_safe]", path, res.Items)
		}
	}

	// ActivityWriter recorded both search queries.
	act.mu.Lock()
	searchRows := len(act.rows[parityScope])
	act.mu.Unlock()
	if searchRows != 2 {
		t.Fatalf("expected 2 ActionSearch rows recorded by embedded DiscoveryHandler, got %d", searchRows)
	}

	// Both /rankings & /v1/rankings and /recommend & /v1/recommend enforce forced_filters + exclude_hidden.
	for _, path := range []string{
		"/api/v1/intelligence/rankings",
		"/api/v1/intelligence/v1/rankings",
		"/api/v1/intelligence/recommend",
		"/api/v1/intelligence/v1/recommend",
	} {
		resp := post(path, tok, nil, map[string]any{"exclude_hidden": true})
		var res recommend.RankingsResult
		_ = json.NewDecoder(resp.Body).Decode(&res)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || len(res.Items) != 1 || res.Items[0].ID != "e_safe" {
			t.Fatalf("POST %s = %d items=%+v, want 200 [e_safe]", path, resp.StatusCode, res.Items)
		}
	}

	// Identity locking rejects mismatched user_id (body & header) with 403.
	resp := post("/api/v1/intelligence/recommend", tok, nil, map[string]any{"user_id": parityBobID})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("body user_id mismatch = %d, want 403", resp.StatusCode)
	}
	resp = post("/api/v1/intelligence/recommend", tok, map[string]string{client.HeaderUserID: parityBobID}, map[string]any{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("header user_id mismatch = %d, want 403", resp.StatusCode)
	}

	// Scope mismatch -> 403; missing/API key -> 401; nil verifier -> 501.
	resp = post("/api/v1/intelligence/rankings", tok, map[string]string{client.HeaderExpectedScope: "other-scope"}, map[string]any{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("scope mismatch = %d, want 403", resp.StatusCode)
	}
	resp = post("/api/v1/intelligence/rankings", paritySvcKey, nil, map[string]any{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("non-query-token bearer = %d, want 401", resp.StatusCode)
	}
	nilSrv := httptest.NewServer(eng.DiscoveryHandler(nil))
	defer nilSrv.Close()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, nilSrv.URL+"/search", bytes.NewReader([]byte(`{"query":"a"}`)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)
	nilResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	nilResp.Body.Close()
	if nilResp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("nil verifier = %d, want 501", nilResp.StatusCode)
	}
}

func TestEventSchemaEmbeddedRemoteParity(t *testing.T) {
	now := time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	runParity := func(t *testing.T, c *client.Client, act *mockActivityRecorder) {
		ctx := t.Context()

		// 1. Default schema is non-strict with zero custom rules.
		initSpec, err := c.GetEventSchema(ctx)
		if err != nil || initSpec.Strict || len(initSpec.Rules) != 0 {
			t.Fatalf("initial GetEventSchema = %+v, err=%v", initSpec, err)
		}

		// 2. RegisterEventSchema upserts a custom progress rule with PropertyMap.
		regSpec, err := c.RegisterEventSchema(ctx, behavior.EventRule{
			Event:               "comic_page_read",
			Signal:              behavior.SignalProgress,
			Weight:              2.0,
			ExtractReadingState: true,
			PropertyMap:         &behavior.PropertyMap{Current: "pg", Furthest: "max_pg", Length: "total_pg"},
		})
		if err != nil || len(regSpec.Rules) != 1 || regSpec.Rules[0].Event != "comic_page_read" {
			t.Fatalf("RegisterEventSchema = %+v, err=%v", regSpec, err)
		}

		// 3. Record custom event -> mapped to ActionProgress using custom PropertyMap!
		if _, err := c.RecordEvent(ctx, behavior.EventInput{
			Event:      "comic_page_read",
			UserID:     parityAliceID,
			Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: "11111111-1111-4111-8111-111111111111"},
			Properties: map[string]any{"pg": 7, "max_pg": 9, "total_pg": 12, "unit": "page"},
		}); err != nil {
			t.Fatalf("RecordEvent(comic_page_read): %v", err)
		}
		act.mu.Lock()
		rows := append([]activity.Row(nil), act.rows[parityScope]...)
		act.mu.Unlock()
		if len(rows) != 1 || rows[0].Action != activity.ActionProgress || rows[0].Current != 7 || rows[0].Furthest != 9 || rows[0].Length != 12 {
			t.Fatalf("mapped custom row = %+v", rows)
		}

		// 4. PutEventSchema replaces rules and turns on Strict=true.
		putSpec, err := c.PutEventSchema(ctx, behavior.SchemaSpec{
			Strict: true,
			Rules: []behavior.EventRule{
				{Event: "vip_unlock", Signal: behavior.SignalConversion, Weight: 5.0, ServerOnly: true},
			},
		})
		if err != nil || !putSpec.Strict || len(putSpec.Rules) != 1 || putSpec.Rules[0].Event != "vip_unlock" {
			t.Fatalf("PutEventSchema = %+v, err=%v", putSpec, err)
		}

		// 5. GetEventSchema matches PutEventSchema identically.
		gotSpec, err := c.GetEventSchema(ctx)
		if err != nil || !reflect.DeepEqual(gotSpec, putSpec) {
			t.Fatalf("GetEventSchema = %+v, want %+v, err=%v", gotSpec, putSpec, err)
		}

		// 6. Strict mode rejects unregistered events and accepts registered custom event.
		if _, err := c.RecordEvent(ctx, behavior.EventInput{
			Event:  "comic_page_read",
			UserID: parityAliceID,
		}); err == nil {
			t.Fatal("expected strict mode to reject replaced event comic_page_read")
		}
		if _, err := c.RecordEvent(ctx, behavior.EventInput{
			Event:         "vip_unlock",
			UserID:        parityAliceID,
			Value:         behavior.Float64(9.99),
			ValueCurrency: "USD",
		}); err != nil {
			t.Fatalf("RecordEvent(vip_unlock): %v", err)
		}
	}

	t.Run("embedded", func(t *testing.T) {
		store := newParityMemoryStore(nowFn)
		act := newMockActivityRecorder()
		eng, err := embedded.NewWithStores(embedded.Stores{
			Profiles:       store,
			Behavior:       store,
			ActivityWriter: act,
		}, embedded.WithNow(nowFn))
		if err != nil {
			t.Fatalf("embedded.NewWithStores: %v", err)
		}
		runParity(t, eng.Scope(parityScope), act)
	})

	t.Run("remote", func(t *testing.T) {
		store := newParityMemoryStore(nowFn)
		act := newMockActivityRecorder()
		adminSecret := "ui_adm_parity_schema_key_001"
		srv, err := server.New(server.Config{
			Keys: []server.APIKey{
				{Scope: parityScope, Secret: adminSecret, Role: server.RoleAdmin, Name: "schema-admin"},
				{Scope: parityScope, Secret: paritySvcKey, Role: server.RoleService, Name: "schema-svc"},
			},
			Profiles:       store,
			Behavior:       store,
			ActivityWriter: act,
			Now:            nowFn,
		})
		if err != nil {
			t.Fatalf("server.New: %v", err)
		}
		ts := httptest.NewServer(srv)
		defer ts.Close()

		adminClient, err := client.New(client.Config{
			BaseURL:       ts.URL,
			APIKey:        adminSecret,
			ExpectedScope: parityScope,
		})
		if err != nil {
			t.Fatalf("client.New(admin): %v", err)
		}
		svcClient, err := client.New(client.Config{
			BaseURL:       ts.URL,
			APIKey:        paritySvcKey,
			ExpectedScope: parityScope,
		})
		if err != nil {
			t.Fatalf("client.New(svc): %v", err)
		}

		// Admin manages schema; Service records events using the persisted schema.
		ctx := t.Context()
		initSpec, err := adminClient.GetEventSchema(ctx)
		if err != nil || initSpec.Strict || len(initSpec.Rules) != 0 {
			t.Fatalf("remote initial GetEventSchema = %+v, err=%v", initSpec, err)
		}
		regSpec, err := adminClient.RegisterEventSchema(ctx, behavior.EventRule{
			Event:               "comic_page_read",
			Signal:              behavior.SignalProgress,
			Weight:              2.0,
			ExtractReadingState: true,
			PropertyMap:         &behavior.PropertyMap{Current: "pg", Furthest: "max_pg", Length: "total_pg"},
		})
		if err != nil || len(regSpec.Rules) != 1 {
			t.Fatalf("remote RegisterEventSchema = %+v, err=%v", regSpec, err)
		}
		if _, err := svcClient.RecordEvent(ctx, behavior.EventInput{
			Event:      "comic_page_read",
			UserID:     parityAliceID,
			Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: "11111111-1111-4111-8111-111111111111"},
			Properties: map[string]any{"pg": 7, "max_pg": 9, "total_pg": 12, "unit": "page"},
		}); err != nil {
			t.Fatalf("remote RecordEvent(comic_page_read): %v", err)
		}
		act.mu.Lock()
		rows := append([]activity.Row(nil), act.rows[parityScope]...)
		act.mu.Unlock()
		if len(rows) != 1 || rows[0].Action != activity.ActionProgress || rows[0].Current != 7 || rows[0].Furthest != 9 || rows[0].Length != 12 {
			t.Fatalf("remote mapped custom row = %+v", rows)
		}
		putSpec, err := adminClient.PutEventSchema(ctx, behavior.SchemaSpec{
			Strict: true,
			Rules: []behavior.EventRule{
				{Event: "vip_unlock", Signal: behavior.SignalConversion, Weight: 5.0, ServerOnly: true},
			},
		})
		if err != nil || !putSpec.Strict || len(putSpec.Rules) != 1 {
			t.Fatalf("remote PutEventSchema = %+v, err=%v", putSpec, err)
		}
		gotSpec, err := svcClient.GetEventSchema(ctx)
		if err != nil || !reflect.DeepEqual(gotSpec, putSpec) {
			t.Fatalf("remote svc GetEventSchema = %+v, want %+v, err=%v", gotSpec, putSpec, err)
		}
		if _, err := svcClient.RecordEvent(ctx, behavior.EventInput{
			Event:  "comic_page_read",
			UserID: parityAliceID,
		}); err == nil {
			t.Fatal("expected remote strict mode to reject comic_page_read")
		}
		if _, err := svcClient.RecordEvent(ctx, behavior.EventInput{
			Event:         "vip_unlock",
			UserID:        parityAliceID,
			Value:         behavior.Float64(9.99),
			ValueCurrency: "USD",
		}); err != nil {
			t.Fatalf("remote RecordEvent(vip_unlock): %v", err)
		}
	})
}

func TestDiscoveryCompletenessEmbeddedRemoteParity(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	runParity := func(t *testing.T, c *client.Client, act *mockActivityRecorder) {
		ctx := t.Context()
		t1 := now.Add(-72 * time.Hour)
		t2 := now.Add(-48 * time.Hour)
		t3 := now.Add(-24 * time.Hour)
		if _, err := c.UpsertCatalogItems(ctx,
			catalog.Item{
				System: "contentkit", Type: "gallery", ID: "ULID_ItemA", Title: "Alpha",
				Tags: []string{"mecha", "sci-fi"}, Creators: []string{"rin"}, Language: "en",
				Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 30},
				PublishedAt: &t1, Active: true,
			},
			catalog.Item{
				System: "contentkit", Type: "gallery", ID: "ULID_ItemB", Title: "Beta",
				Tags: []string{"mecha"}, Creators: []string{"rin"}, Language: "en",
				Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 90},
				PublishedAt: &t2, Active: true,
			},
			catalog.Item{
				System: "contentkit", Type: "gallery", ID: "ULID_ItemC", Title: "Gamma",
				Tags: []string{"romance"}, Creators: []string{"mika"}, Language: "ja",
				Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 15},
				PublishedAt: &t3, Active: true,
			},
		); err != nil {
			t.Fatalf("UpsertCatalogItems: %v", err)
		}

		// Empty-query browse with pagination, sort, and facet counts MUST NOT log ActionSearch!
		p1, err := c.Search(ctx, recommend.SearchQuery{
			System:          "contentkit",
			Sort:            "numeric:pages:desc",
			Limit:           2,
			Offset:          0,
			FacetsRequested: []string{"tags", "language"},
		})
		if err != nil {
			t.Fatalf("Search browse p1: %v", err)
		}
		if p1.Total != 3 || !p1.HasMore || len(p1.Items) != 2 || p1.Items[0].ID != "ULID_ItemB" || p1.Items[1].ID != "ULID_ItemA" {
			t.Fatalf("browse p1 unexpected: %+v", p1)
		}
		if len(p1.FacetCounts["tags"]) == 0 || p1.FacetCounts["tags"][0] != (recommend.FacetCount{Value: "mecha", Count: 2}) {
			t.Fatalf("browse p1 facet_counts unexpected: %+v", p1.FacetCounts)
		}
		act.mu.Lock()
		browseRows := len(act.rows[parityScope])
		act.mu.Unlock()
		if browseRows != 0 {
			t.Fatalf("empty-query browse logged %d activity rows, want 0", browseRows)
		}

		p2, err := c.Search(ctx, recommend.SearchQuery{
			System: "contentkit",
			Sort:   "numeric:pages:desc",
			Limit:  2,
			Offset: 2,
		})
		if err != nil {
			t.Fatalf("Search browse p2: %v", err)
		}
		if p2.Total != 3 || p2.HasMore || len(p2.Items) != 1 || p2.Items[0].ID != "ULID_ItemC" {
			t.Fatalf("browse p2 unexpected: %+v", p2)
		}

		// Non-empty search DOES log ActionSearch.
		if _, err := c.Search(ctx, recommend.SearchQuery{System: "contentkit", Query: "Alpha"}); err != nil {
			t.Fatalf("Search(Alpha): %v", err)
		}
		act.mu.Lock()
		searchRows := len(act.rows[parityScope])
		act.mu.Unlock()
		if searchRows != 1 {
			t.Fatalf("non-empty search logged %d rows, want 1", searchRows)
		}

		// Similar parity (including missing seed error and IDIn case sensitivity).
		sim, err := c.Similar(ctx, recommend.SimilarQuery{
			System:          "contentkit",
			Type:            "gallery",
			ID:              "ULID_ItemA",
			FacetsRequested: []string{"tags"},
			Limit:           5,
		})
		if err != nil {
			t.Fatalf("Similar: %v", err)
		}
		if sim.Total != 2 || sim.HasMore || len(sim.Items) != 2 || sim.Items[0].ID != "ULID_ItemB" || sim.Items[0].Reason != "creator_similar" || sim.Items[1].ID != "ULID_ItemC" || sim.Items[1].Reason != "facet_similar" {
			t.Fatalf("Similar unexpected: %+v", sim)
		}
		if _, err := c.Similar(ctx, recommend.SimilarQuery{
			System: "contentkit", Type: "gallery", ID: "missing-id",
		}); err == nil {
			t.Fatal("expected error for missing seed in Similar")
		}

		// Filter.IDIn case sensitivity.
		idRes, err := c.Rankings(ctx, recommend.RankingsQuery{
			System:  "contentkit",
			AllTime: true,
			Filter:  &catalog.Filter{IDIn: []string{"ULID_ItemB", "ulid_itema"}},
		})
		if err != nil {
			t.Fatalf("Rankings AllTime + IDIn: %v", err)
		}
		if idRes.Total != 1 || len(idRes.Items) != 1 || idRes.Items[0].ID != "ULID_ItemB" {
			t.Fatalf("Rankings IDIn unexpected: %+v", idRes)
		}
	}

	t.Run("embedded", func(t *testing.T) {
		mem := newParityMemoryStore(nowFn)
		act := &mockActivityRecorder{rows: map[string][]activity.Row{}}
		eng, err := embedded.NewWithStores(embedded.Stores{
			Catalog:        parityCatalog{m: mem},
			Behavior:       mem,
			ActivityWriter: act,
		}, embedded.WithNow(nowFn))
		if err != nil {
			t.Fatal(err)
		}
		runParity(t, eng.Scope(parityScope), act)

		// Also verify embedded DiscoveryHandler enforces Claims.System lock on /similar and empty-query browse guard!
		qtKey := querytoken.SigningKey{Scope: parityScope, Secret: []byte("embedded-sys-lock-secret-key-0123456789")}
		signer, _ := querytoken.NewSigner(qtKey)
		signer.WithNow(nowFn)
		verifier, _ := querytoken.NewVerifier(qtKey)
		verifier.WithNow(nowFn)
		dh := httptest.NewServer(eng.DiscoveryHandler(verifier))
		defer dh.Close()

		sysTok, err := signer.Sign(querytoken.Claims{System: "contentkit", UserID: parityAliceID})
		if err != nil {
			t.Fatal(err)
		}
		postDH := func(path string, body map[string]any) *http.Response {
			raw, _ := json.Marshal(body)
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, dh.URL+path, bytes.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+sysTok)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			return resp
		}
		for _, tc := range []struct {
			path string
			body map[string]any
		}{
			{"/search", map[string]any{"system": "other_sys"}},
			{"/recommend", map[string]any{"system": "other_sys"}},
			{"/rankings", map[string]any{"system": "other_sys"}},
			{"/similar", map[string]any{"system": "other_sys", "type": "gallery", "id": "ULID_ItemA"}},
		} {
			resp := postDH(tc.path, tc.body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("DiscoveryHandler %s mismatched system = %d, want 403", tc.path, resp.StatusCode)
			}
		}
		// Empty-query browse via DiscoveryHandler does NOT add an activity row.
		act.mu.Lock()
		beforeBrowse := len(act.rows[parityScope])
		act.mu.Unlock()
		resp := postDH("/v1/search", map[string]any{"sort": "title"})
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("DiscoveryHandler browse = %d, want 200", resp.StatusCode)
		}
		act.mu.Lock()
		afterBrowse := len(act.rows[parityScope])
		act.mu.Unlock()
		if afterBrowse != beforeBrowse {
			t.Fatalf("DiscoveryHandler empty-query browse logged %d rows, want 0", afterBrowse-beforeBrowse)
		}
		// POST /v1/similar via DiscoveryHandler returns 200 for existing seed and 404 for missing seed.
		resp = postDH("/v1/similar", map[string]any{"type": "gallery", "id": "ULID_ItemA"})
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("DiscoveryHandler /v1/similar = %d, want 200", resp.StatusCode)
		}
		resp = postDH("/v1/similar", map[string]any{"type": "gallery", "id": "nope"})
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("DiscoveryHandler /v1/similar missing = %d, want 404", resp.StatusCode)
		}
	})

	t.Run("remote", func(t *testing.T) {
		mem := newParityMemoryStore(nowFn)
		act := &mockActivityRecorder{rows: map[string][]activity.Row{}}
		srv, err := server.New(server.Config{
			Keys:           []server.APIKey{{Scope: parityScope, Role: server.RoleService, Secret: paritySvcKey}},
			Catalog:        parityCatalog{m: mem},
			Behavior:       mem,
			ActivityWriter: act,
			Now:            nowFn,
		})
		if err != nil {
			t.Fatal(err)
		}
		ts := httptest.NewServer(srv)
		defer ts.Close()
		c, err := client.New(client.Config{BaseURL: ts.URL, APIKey: paritySvcKey, ExpectedScope: parityScope})
		if err != nil {
			t.Fatal(err)
		}
		runParity(t, c, act)
	})
}

type memReadingStateStore struct {
	mu   sync.Mutex
	now  func() time.Time
	seq  int64
	rows map[string]activity.ReadingState // scope:user:content
}

func newMemReadingStateStore(now func() time.Time) *memReadingStateStore {
	return &memReadingStateStore{
		now:  now,
		rows: map[string]activity.ReadingState{},
	}
}

func (m *memReadingStateStore) ApplyReadingStates(_ context.Context, scope string, deltas []activity.ReadingStateDelta) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now().UTC()
	for _, d := range deltas {
		k := scope + ":" + d.UserID.String() + ":" + d.ContentID.String()
		existing, ok := m.rows[k]
		m.seq++
		var dayStr string
		if !d.Day.IsZero() {
			dayStr = d.Day.UTC().Format(time.DateOnly)
		}
		var ls *time.Time
		if !d.LastSeen.IsZero() {
			t := d.LastSeen.UTC()
			ls = &t
		}
		var pos *uint32
		if d.Position != nil {
			p := *d.Position
			pos = &p
		}
		if !ok || existing.DeletedAt != nil {
			hidden := false
			if d.Hidden != nil {
				hidden = *d.Hidden
			}
			m.rows[k] = activity.ReadingState{
				Scope:       scope,
				UserID:      d.UserID.String(),
				ContentID:   d.ContentID.String(),
				ContentKind: d.ContentKind,
				VersionID:   d.VersionID,
				Day:         dayStr,
				LastSeen:    ls,
				Outcome:     d.Outcome,
				Furthest:    d.Furthest,
				Position:    pos,
				Hidden:      hidden,
				UpdatedAt:   now,
				ChangeSeq:   m.seq,
			}
			continue
		}
		if d.ContentKind != "" {
			existing.ContentKind = d.ContentKind
		}
		if d.VersionID != "" {
			existing.VersionID = d.VersionID
		}
		if dayStr != "" && (existing.Day == "" || dayStr < existing.Day) {
			existing.Day = dayStr
		}
		if ls != nil && (existing.LastSeen == nil || ls.After(*existing.LastSeen)) {
			existing.LastSeen = ls
		}
		if d.Outcome > existing.Outcome {
			existing.Outcome = d.Outcome
		}
		if d.Furthest > existing.Furthest {
			existing.Furthest = d.Furthest
		}
		if pos != nil {
			existing.Position = pos
		}
		if d.Hidden != nil {
			existing.Hidden = *d.Hidden
		}
		existing.UpdatedAt = now
		existing.ChangeSeq = m.seq
		m.rows[k] = existing
	}
	return nil
}

func (m *memReadingStateStore) ListReadingState(_ context.Context, scope, userID string, opts activity.ListReadingStateOptions) (activity.ReadingStatePage, error) {
	norm, err := activity.ValidateListReadingStateOptions(scope, userID, opts)
	if err != nil {
		return activity.ReadingStatePage{Items: []activity.ReadingState{}}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var list []activity.ReadingState
	for _, r := range m.rows {
		if r.Scope != norm.Scope || r.UserID != norm.UserID || r.DeletedAt != nil {
			continue
		}
		if norm.ContentKind != "" && r.ContentKind != norm.ContentKind {
			continue
		}
		if len(norm.ContentIDs) > 0 && !slices.Contains(norm.ContentIDs, r.ContentID) {
			continue
		}
		if norm.Hidden != nil && r.Hidden != *norm.Hidden {
			continue
		}
		if norm.MinOutcome != nil && r.Outcome < *norm.MinOutcome {
			continue
		}
		if norm.Cursor != nil {
			if norm.Cursor.LastSeen != nil {
				if r.LastSeen != nil {
					if r.LastSeen.After(*norm.Cursor.LastSeen) {
						continue
					}
					if r.LastSeen.Equal(*norm.Cursor.LastSeen) && r.ContentID <= norm.Cursor.ContentID {
						continue
					}
				}
			} else {
				if r.LastSeen != nil || r.ContentID <= norm.Cursor.ContentID {
					continue
				}
			}
		}
		list = append(list, r)
	}
	sort.Slice(list, func(i, j int) bool {
		a, b := list[i], list[j]
		switch {
		case a.LastSeen != nil && b.LastSeen == nil:
			return true
		case a.LastSeen == nil && b.LastSeen != nil:
			return false
		case a.LastSeen != nil && b.LastSeen != nil && !a.LastSeen.Equal(*b.LastSeen):
			return a.LastSeen.After(*b.LastSeen)
		default:
			return a.ContentID < b.ContentID
		}
	})
	page := activity.ReadingStatePage{Items: []activity.ReadingState{}}
	if len(list) > norm.Limit {
		list = list[:norm.Limit]
		last := list[norm.Limit-1]
		page.NextCursor = activity.EncodeReadingStateListCursor(norm.Scope, norm.Filter, last.LastSeen, last.ContentID)
		page.HasMore = true
	}
	page.Items = append(page.Items, list...)
	return page, nil
}

func (m *memReadingStateStore) DeleteReadingState(_ context.Context, scope, userID, contentID string) error {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return err
	}
	cid, err := activity.ValidateContentID(contentID)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := scope + ":" + uid + ":" + cid
	if r, ok := m.rows[k]; ok && r.DeletedAt == nil {
		now := m.now().UTC()
		m.seq++
		r.DeletedAt = &now
		r.UpdatedAt = now
		r.ChangeSeq = m.seq
		m.rows[k] = r
	}
	return nil
}

func (m *memReadingStateStore) ClearReadingState(_ context.Context, scope, userID, contentKind string) (int64, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return 0, err
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return 0, err
	}
	kind, err := activity.ValidateOptionalContentKind(contentKind)
	if err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	now := m.now().UTC()
	for k, r := range m.rows {
		if r.Scope != scope || r.UserID != uid || r.DeletedAt != nil {
			continue
		}
		if kind != "" && r.ContentKind != kind {
			continue
		}
		m.seq++
		t := now
		r.DeletedAt = &t
		r.UpdatedAt = t
		r.ChangeSeq = m.seq
		m.rows[k] = r
		n++
	}
	return n, nil
}

func (m *memReadingStateStore) ListReadingStateChanges(_ context.Context, scope string, opts activity.ListReadingStateChangesOptions) (activity.ReadingStateChangesPage, error) {
	norm, err := activity.ValidateListReadingStateChangesOptions(scope, opts)
	if err != nil {
		return activity.ReadingStateChangesPage{Changes: []activity.ReadingState{}}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var list []activity.ReadingState
	var maxSeq int64
	for _, r := range m.rows {
		if r.Scope != norm.Scope {
			continue
		}
		if norm.UserID != "" && r.UserID != norm.UserID {
			continue
		}
		if r.ChangeSeq > maxSeq {
			maxSeq = r.ChangeSeq
		}
		if norm.Cursor != nil {
			if r.ChangeSeq <= norm.Cursor.Seq {
				continue
			}
		} else if !norm.Since.IsZero() && r.UpdatedAt.Before(norm.Since) {
			continue
		}
		list = append(list, r)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ChangeSeq < list[j].ChangeSeq })
	page := activity.ReadingStateChangesPage{Changes: []activity.ReadingState{}}
	if len(list) > norm.Limit {
		list = list[:norm.Limit]
		page.HasMore = true
	}
	page.Changes = append(page.Changes, list...)
	hw := maxSeq
	if len(page.Changes) > 0 {
		hw = page.Changes[len(page.Changes)-1].ChangeSeq
	} else if norm.Cursor != nil {
		hw = norm.Cursor.Seq
	}
	page.NextCursor = activity.EncodeReadingStateChangeCursor(norm.Scope, norm.UserID, hw)
	return page, nil
}

type mockForgetStore struct {
	mu    sync.Mutex
	calls []struct {
		scope    string
		subjects []uuid.UUID
		kind     string
		ids      []uuid.UUID
	}
}

func (f *mockForgetStore) Forget(_ context.Context, scope string, subjects []uuid.UUID, contentKind string, contentIDs []uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, struct {
		scope    string
		subjects []uuid.UUID
		kind     string
		ids      []uuid.UUID
	}{
		scope:    scope,
		subjects: slices.Clone(subjects),
		kind:     contentKind,
		ids:      slices.Clone(contentIDs),
	})
	return nil
}

func TestEmbeddedRemoteParityReadingStateAndWebhooks(t *testing.T) {
	const whSecret = "whsec_reading_state_parity_test_secret"
	baseNow := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	c1 := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	c2 := uuid.MustParse("22222222-2222-4222-8222-222222222222")
	c3 := uuid.MustParse("33333333-3333-4333-8333-333333333333")

	type receivedWebhook struct {
		EventType string
		Scope     string
		Body      []byte
	}

	type paritySummary struct {
		page1IDs       []string
		page1HasMore   bool
		page2IDs       []string
		c1Outcome      int16
		c1Version      string
		filteredIDs    []string
		afterDeleteIDs []string
		clearedCount   int64
		tombstoneSeen  bool
		caughtUpEchoed bool
		forgetCalls    int
		webhookTypes   []string
	}

	runScenario := func(t *testing.T, mode string) paritySummary {
		t.Helper()
		ctx := context.Background()
		curTime := baseNow
		nowFn := func() time.Time { return curTime }

		var whMu sync.Mutex
		var received []receivedWebhook
		whServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			if err := webhook.VerifyAt(whSecret, r.Header, raw, webhook.DefaultMaxSkew, curTime); err != nil {
				http.Error(w, "bad signature: "+err.Error(), http.StatusUnauthorized)
				return
			}
			whMu.Lock()
			received = append(received, receivedWebhook{
				EventType: r.Header.Get(webhook.HeaderEvent),
				Scope:     r.Header.Get(webhook.HeaderScope),
				Body:      raw,
			})
			whMu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		}))
		defer whServer.Close()

		mem := newParityMemoryStore(nowFn)
		rsStore := newMemReadingStateStore(nowFn)
		forget := &mockForgetStore{}
		disp := webhook.NewDispatcher(webhook.DispatcherConfig{AllowLoopback: true, Now: nowFn})
		ep := webhook.Endpoint{URL: whServer.URL, Secret: whSecret}

		var (
			c       *client.Client
			flushRS func()
			closeFn func()
		)
		if mode == "embedded" {
			eng, err := embedded.NewWithStores(embedded.Stores{
				Behavior:          mem,
				ReadingStateStore: rsStore,
				ActivityForget:    forget,
				WebhookDispatcher: disp,
				ReadingStateWebhooks: []embedded.ReadingStateWebhookConfig{
					{Scope: parityScope, Endpoint: ep},
				},
			}, embedded.WithNow(nowFn))
			if err != nil {
				t.Fatal(err)
			}
			if eng.ReadingState() == nil {
				t.Fatal("embedded engine must auto-create ReadingStateExtractor when ReadingStateStore is present")
			}
			c = eng.Scope(parityScope)
			flushRS = func() {
				if err := eng.ReadingState().Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
			}
			closeFn = func() { _ = eng.Close(ctx) }
		} else {
			srv, err := server.New(server.Config{
				Keys:              []server.APIKey{{Scope: parityScope, Role: server.RoleService, Secret: paritySvcKey}},
				Behavior:          mem,
				ReadingStateStore: rsStore,
				ActivityForget:    forget,
				WebhookDispatcher: disp,
				ReadingStateWebhooks: []server.ReadingStateWebhookConfig{
					{Scope: parityScope, Endpoint: ep},
				},
				Now: nowFn,
			})
			if err != nil {
				t.Fatal(err)
			}
			if srv.ReadingState() == nil {
				t.Fatal("server must auto-create ReadingStateExtractor when ReadingStateStore is present")
			}
			ts := httptest.NewServer(srv)
			t.Cleanup(ts.Close)
			c, err = client.New(client.Config{BaseURL: ts.URL, APIKey: paritySvcKey, ExpectedScope: parityScope})
			if err != nil {
				t.Fatal(err)
			}
			flushRS = func() {
				if err := srv.ReadingState().Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
			}
			closeFn = func() { _ = srv.Close(ctx) }
		}

		// Record signed-in content_progress (3/10 = 30% -> OutcomeGood with unified 0.30 threshold!) + version_id.
		if _, err := c.RecordEvents(ctx,
			behavior.EventInput{
				Event:      behavior.KindContentProgress,
				UserID:     parityAliceID,
				Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: c1.String()},
				OccurredAt: curTime.Add(-2 * time.Minute),
				Properties: map[string]any{"version_id": "rev-1", "furthest": 3, "current": 3, "length": 10, "unit": "page"},
			},
			behavior.EventInput{
				Event:      behavior.KindContentProgress,
				UserID:     parityAliceID,
				Subject:    &behavior.Subject{System: "contentkit", Type: "video", ID: c2.String()},
				OccurredAt: curTime.Add(-3 * time.Minute),
				Properties: map[string]any{"version_id": "enc-2", "furthest": 92, "current": 92, "length": 100, "unit": "second"},
			},
			behavior.EventInput{
				Event:      behavior.KindContentHidden,
				UserID:     parityAliceID,
				Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: c3.String()},
				OccurredAt: curTime.Add(-time.Minute),
				Properties: map[string]any{"value": 1},
			},
		); err != nil {
			t.Fatalf("RecordEvents: %v", err)
		}
		flushRS()

		// ListReadingState keyset pagination (limit 2 -> [c1, c2], then [c3]).
		p1, err := c.ListReadingState(ctx, parityAliceID, activity.ListReadingStateOptions{Limit: 2})
		if err != nil {
			t.Fatalf("ListReadingState page1: %v", err)
		}
		p2, err := c.ListReadingState(ctx, parityAliceID, activity.ListReadingStateOptions{Limit: 2, Cursor: p1.NextCursor})
		if err != nil {
			t.Fatalf("ListReadingState page2: %v", err)
		}

		// Filter by content_kind=video & min_outcome=4 (Complete).
		mo := activity.OutcomeComplete
		flt, err := c.ListReadingState(ctx, parityAliceID, activity.ListReadingStateOptions{
			ContentKind: "video",
			MinOutcome:  &mo,
		})
		if err != nil {
			t.Fatalf("ListReadingState filtered: %v", err)
		}

		// Buffer a fresh tick for c1 WITHOUT flushing, then DeleteReadingState(c1) -> Drop must prevent resurrection!
		if _, err := c.RecordEvent(ctx, behavior.EventInput{
			Event:      behavior.KindContentProgress,
			UserID:     parityAliceID,
			Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: c1.String()},
			OccurredAt: curTime.Add(time.Second),
			Properties: map[string]any{"furthest": 8, "current": 8, "length": 10, "unit": "page"},
		}); err != nil {
			t.Fatalf("RecordEvent buffered c1: %v", err)
		}
		chgBeforeDel, err := c.ListReadingStateChanges(ctx, activity.ListReadingStateChangesOptions{UserID: parityAliceID})
		if err != nil {
			t.Fatalf("ListReadingStateChanges before delete: %v", err)
		}
		if err := c.DeleteReadingState(ctx, parityAliceID, c1.String()); err != nil {
			t.Fatalf("DeleteReadingState(c1): %v", err)
		}
		// Flush now: if Drop failed, c1 would resurrect!
		flushRS()
		afterDel, err := c.ListReadingState(ctx, parityAliceID, activity.ListReadingStateOptions{})
		if err != nil {
			t.Fatalf("ListReadingState after delete: %v", err)
		}

		// Incremental changes from cursor must show c1 tombstone, and second poll echoes NextCursor!
		chgAfterDel, err := c.ListReadingStateChanges(ctx, activity.ListReadingStateChangesOptions{
			UserID: parityAliceID,
			Cursor: chgBeforeDel.NextCursor,
		})
		if err != nil {
			t.Fatalf("ListReadingStateChanges after delete: %v", err)
		}
		caughtUp, err := c.ListReadingStateChanges(ctx, activity.ListReadingStateChangesOptions{
			UserID: parityAliceID,
			Cursor: chgAfterDel.NextCursor,
		})
		if err != nil {
			t.Fatalf("ListReadingStateChanges caughtUp: %v", err)
		}

		// ClearReadingState(content_kind="gallery") clears c3 (count=1), keeping c2 (video).
		cleared, err := c.ClearReadingState(ctx, parityAliceID, "gallery")
		if err != nil {
			t.Fatalf("ClearReadingState: %v", err)
		}

		// Wait for async webhooks to finish cleanly via Close.
		closeFn()

		extractIDs := func(items []activity.ReadingState) []string {
			ids := make([]string, len(items))
			for i, it := range items {
				ids[i] = it.ContentID
			}
			return ids
		}
		whMu.Lock()
		whTypes := make([]string, len(received))
		for i, r := range received {
			whTypes[i] = r.EventType
		}
		whMu.Unlock()
		slices.Sort(whTypes)

		tombstone := len(chgAfterDel.Changes) == 1 &&
			chgAfterDel.Changes[0].ContentID == c1.String() &&
			chgAfterDel.Changes[0].DeletedAt != nil

		return paritySummary{
			page1IDs:       extractIDs(p1.Items),
			page1HasMore:   p1.HasMore,
			page2IDs:       extractIDs(p2.Items),
			c1Outcome:      p1.Items[0].Outcome,
			c1Version:      p1.Items[0].VersionID,
			filteredIDs:    extractIDs(flt.Items),
			afterDeleteIDs: extractIDs(afterDel.Items),
			clearedCount:   cleared,
			tombstoneSeen:  tombstone,
			caughtUpEchoed: len(caughtUp.Changes) == 0 && caughtUp.NextCursor == chgAfterDel.NextCursor,
			forgetCalls:    len(forget.calls),
			webhookTypes:   whTypes,
		}
	}

	emb := runScenario(t, "embedded")
	rem := runScenario(t, "remote")

	if !reflect.DeepEqual(emb, rem) {
		t.Fatalf("embedded vs remote reading_state parity mismatch:\nembedded: %+v\nremote:   %+v", emb, rem)
	}
	if emb.c1Outcome != activity.OutcomeGood || emb.c1Version != "rev-1" {
		t.Fatalf("unexpected c1 outcome/version: %+v", emb)
	}
	if !emb.tombstoneSeen || !emb.caughtUpEchoed || emb.clearedCount != 1 || emb.forgetCalls != 2 {
		t.Fatalf("unexpected reading_state summary: %+v", emb)
	}
	if !slices.Contains(emb.webhookTypes, activity.WebhookEventReadingStateUpdated) ||
		!slices.Contains(emb.webhookTypes, activity.WebhookEventReadingStateDeleted) {
		t.Fatalf("expected both updated & deleted webhooks, got %v", emb.webhookTypes)
	}
	// Verify c1 did NOT resurrect after Delete + Flush.
	if slices.Contains(emb.afterDeleteIDs, c1.String()) {
		t.Fatalf("c1 resurrected after DeleteReadingState + Flush: %+v", emb.afterDeleteIDs)
	}
}

func TestParityListCatalogIDs(t *testing.T) {
	type idParitySummary struct {
		activePages        [][]string
		filteredVideoIDs   []string
		withUnpublishedIDs []string
		invalidLimitErr    bool
	}

	runScenario := func(t *testing.T, mode string) idParitySummary {
		t.Helper()
		ctx := context.Background()
		mem := newParityMemoryStore(func() time.Time { return time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC) })
		cat := parityCatalog{m: mem}

		// Seed another scope to confirm strict tenant isolation.
		if err := mem.catalog.Upsert(ctx, "other-scope",
			catalog.Item{System: "contentkit", Type: "gallery", ID: "id_00_other", Title: "Other", Active: true},
		); err != nil {
			t.Fatalf("seed other-scope: %v", err)
		}

		var c *client.Client
		if mode == "embedded" {
			eng, err := embedded.NewWithStores(embedded.Stores{Catalog: cat})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = eng.Close(ctx) })
			c = eng.Scope(parityScope)
		} else {
			srv, err := server.New(server.Config{
				Keys:    []server.APIKey{{Scope: parityScope, Role: server.RoleService, Secret: paritySvcKey}},
				Catalog: cat,
			})
			if err != nil {
				t.Fatal(err)
			}
			ts := httptest.NewServer(srv)
			t.Cleanup(ts.Close)
			c, err = client.New(client.Config{BaseURL: ts.URL, APIKey: paritySvcKey, ExpectedScope: parityScope})
			if err != nil {
				t.Fatal(err)
			}
		}

		if _, err := c.UpsertCatalogItems(ctx,
			catalog.Item{System: "contentkit", Type: "gallery", ID: "g_03", Title: "Three", Active: true},
			catalog.Item{System: "contentkit", Type: "gallery", ID: "g_01", Title: "One", Active: true},
			catalog.Item{System: "contentkit", Type: "gallery", ID: "g_02", Title: "Two", Active: false},
			catalog.Item{System: "contentkit", Type: "gallery", ID: "g_04", Title: "Four", Active: true},
			catalog.Item{System: "contentkit", Type: "video", ID: "v_01", Title: "Video One", Active: true},
		); err != nil {
			t.Fatalf("UpsertCatalogItems: %v", err)
		}

		// Keyset paginate active gallery items 2 at a time.
		var pages [][]string
		afterID := ""
		for {
			res, err := c.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{
				System:   "contentkit",
				ItemType: "gallery",
				AfterID:  afterID,
				Limit:    2,
			})
			if err != nil {
				t.Fatalf("ListCatalogIDs(after=%q): %v", afterID, err)
			}
			pages = append(pages, res.IDs)
			if !res.HasMore {
				if res.NextAfterID != "" {
					t.Fatalf("expected empty NextAfterID when HasMore=false, got %q", res.NextAfterID)
				}
				break
			}
			afterID = res.NextAfterID
		}

		vidRes, err := c.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{
			System:   "contentkit",
			ItemType: "video",
		})
		if err != nil {
			t.Fatalf("ListCatalogIDs video: %v", err)
		}

		unpubRes, err := c.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{
			System:             "contentkit",
			ItemType:           "gallery",
			IncludeUnpublished: true,
		})
		if err != nil {
			t.Fatalf("ListCatalogIDs include_unpublished: %v", err)
		}

		_, badErr := c.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{
			Limit: catalog.MaxListCatalogIDsLimit + 1,
		})

		return idParitySummary{
			activePages:        pages,
			filteredVideoIDs:   vidRes.IDs,
			withUnpublishedIDs: unpubRes.IDs,
			invalidLimitErr:    badErr != nil,
		}
	}

	emb := runScenario(t, "embedded")
	rem := runScenario(t, "remote")

	if !reflect.DeepEqual(emb, rem) {
		t.Fatalf("embedded vs remote ListCatalogIDs parity mismatch:\nembedded: %+v\nremote:   %+v", emb, rem)
	}
	wantPages := [][]string{{"g_01", "g_03"}, {"g_04"}}
	if !reflect.DeepEqual(emb.activePages, wantPages) {
		t.Fatalf("activePages = %v, want %v", emb.activePages, wantPages)
	}
	if !slices.Equal(emb.filteredVideoIDs, []string{"v_01"}) {
		t.Fatalf("filteredVideoIDs = %v, want [v_01]", emb.filteredVideoIDs)
	}
	if !slices.Equal(emb.withUnpublishedIDs, []string{"g_01", "g_02", "g_03", "g_04"}) {
		t.Fatalf("withUnpublishedIDs = %v, want [g_01 g_02 g_03 g_04]", emb.withUnpublishedIDs)
	}
	if !emb.invalidLimitErr {
		t.Fatalf("expected invalid limit error")
	}
}
