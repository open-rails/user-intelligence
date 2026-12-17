package embedded

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/recommend"
)

type scopedBackend struct {
	engine *Engine
	scope  string
}

var _ client.Backend = (*scopedBackend)(nil)

func (b *scopedBackend) Live(_ context.Context) error {
	return nil
}

func (b *scopedBackend) Ready(ctx context.Context) error {
	return b.engine.Ready(ctx)
}

// UpsertProfileInput atomically upserts traits, billing, consent, and optional
// timezone (including explicit empty-string clear via non-nil *string) for userID.
func (e *Engine) UpsertProfileInput(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error) {
	if e.profiles == nil {
		return profiles.Profile{}, fmt.Errorf("%w: profiles", ErrNotConfigured)
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}
	if upserter, ok := e.profiles.(ProfileUpserter); ok {
		return upserter.Upsert(ctx, scope, uid, in)
	}
	var p profiles.Profile
	if in.Traits != nil || (in.Billing == nil && in.Consent == nil && in.Timezone == nil) {
		p, err = e.profiles.UpsertTraits(ctx, scope, uid, in.Traits)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Billing != nil {
		p, err = e.profiles.UpdateBilling(ctx, scope, uid, *in.Billing)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Consent != nil {
		p, err = e.profiles.SetConsent(ctx, scope, uid, *in.Consent)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Timezone != nil {
		tzStore, ok := e.profiles.(ProfileTimezoneStore)
		if !ok {
			return profiles.Profile{}, fmt.Errorf("%w: profiles_timezone", ErrNotConfigured)
		}
		p, err = tzStore.SetTimezone(ctx, scope, uid, *in.Timezone)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	return p, nil
}

func (b *scopedBackend) UpsertProfile(ctx context.Context, profile client.ProfileUpsert) (profiles.Profile, error) {
	in := profiles.UpsertInput{
		Traits:  profile.Traits,
		Billing: profile.Billing,
		Consent: profile.Consent,
	}
	if tz := strings.TrimSpace(profile.Timezone); tz != "" {
		in.Timezone = &tz
	}
	return b.engine.UpsertProfileInput(ctx, b.scope, profile.UserID, in)
}

func (b *scopedBackend) GetProfile(ctx context.Context, userID string) (profiles.Profile, error) {
	if b.engine.profiles == nil {
		return profiles.Profile{}, fmt.Errorf("%w: profiles", ErrNotConfigured)
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}
	return b.engine.profiles.Get(ctx, b.scope, uid)
}

func (b *scopedBackend) EraseUser(ctx context.Context, userID string, params client.EraseParams) error {
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return err
	}
	b.engine.dropReadingStateUser(b.scope, uid)
	if b.engine.pool != nil && b.engine.pgProfiles != nil && b.engine.pgBehavior != nil && b.engine.pgPolls != nil {
		return pgx.BeginFunc(ctx, b.engine.pool, func(tx pgx.Tx) error {
			return b.engine.eraseUserTx(ctx, tx, b.scope, uid, params)
		})
	}
	if b.engine.eraser != nil {
		var hashes [][]byte
		if he, ok := b.engine.eraser.(VisitorHashEraser); ok {
			hashes, err = he.EraseUserReturningHashes(ctx, b.scope, uid)
			if err != nil {
				return err
			}
		} else if err := b.engine.eraser.EraseUser(ctx, b.scope, uid); err != nil {
			return err
		}
		if b.engine.activityEraser != nil {
			if err := b.engine.activityEraser.Erase(ctx, b.scope, activitySubjects(b.scope, uid, hashes), b.engine.now().UTC()); err != nil {
				return fmt.Errorf("embedded: erase activity: %w", err)
			}
		}
		return nil
	}
	// Non-pool mode (e.g. unit tests with injected in-memory stores):
	// invoke EraseUser on every unique configured store implementing UserEraser.
	seen := map[any]struct{}{}
	var erasedHashes [][]byte
	for _, candidate := range []any{
		b.engine.profiles,
		b.engine.behavior,
		b.engine.feedback,
		b.engine.journeyFun,
		b.engine.polls,
		b.engine.pollsAdmin,
	} {
		if candidate == nil {
			continue
		}
		if _, dup := seen[candidate]; dup {
			continue
		}
		seen[candidate] = struct{}{}
		if he, ok := candidate.(VisitorHashEraser); ok {
			hashes, err := he.EraseUserReturningHashes(ctx, b.scope, uid)
			if err != nil {
				return err
			}
			erasedHashes = append(erasedHashes, hashes...)
			continue
		}
		if eraser, ok := candidate.(UserEraser); ok {
			if err := eraser.EraseUser(ctx, b.scope, uid); err != nil {
				return err
			}
		}
	}
	if b.engine.activityEraser != nil {
		if err := b.engine.activityEraser.Erase(ctx, b.scope, activitySubjects(b.scope, uid, erasedHashes), b.engine.now().UTC()); err != nil {
			return fmt.Errorf("embedded: erase activity: %w", err)
		}
	}
	return nil
}

func (b *scopedBackend) eventSchema(ctx context.Context) (*behavior.Schema, error) {
	return b.engine.EventSchemaForScope(ctx, b.scope)
}

func (b *scopedBackend) listVisitorLinks(ctx context.Context) ([]activity.Link, error) {
	if lister, ok := b.engine.behavior.(activity.VisitorLinkLister); ok && lister != nil {
		return lister.ListVisitorLinks(ctx, b.scope, time.Time{})
	}
	return nil, nil
}

func (b *scopedBackend) listVisitorLinksForUser(ctx context.Context, userID string) ([]activity.Link, error) {
	if uid := strings.TrimSpace(userID); uid != "" {
		if byUser, ok := b.engine.behavior.(activity.UserVisitorLinkLister); ok && byUser != nil {
			return byUser.ListVisitorLinksByUser(ctx, b.scope, uid)
		}
	}
	return b.listVisitorLinks(ctx)
}

func (b *scopedBackend) RecordEvents(ctx context.Context, events []behavior.EventInput) (client.EventBatchResult, error) {
	return b.engine.RecordEventsWithIngestCheck(ctx, b.scope, events, false)
}

// RecordEventsWithIngestCheck validates and persists a slice of events in scope
// through a single unified pipeline (supporting ClickHouse ActivityWriter,
// ReadingStateExtractor, and PostgreSQL fallback). When isBrowserIngest is true,
// ServerOnly schema rules are rejected with code "forbidden".
func (e *Engine) RecordEventsWithIngestCheck(ctx context.Context, scope string, events []behavior.EventInput, isBrowserIngest bool) (client.EventBatchResult, error) {
	empty := client.EventBatchResult{Rejected: []client.BatchRejection{}, Events: []behavior.Event{}}
	if e.behavior == nil && e.activityWriter == nil {
		return empty, fmt.Errorf("%w: behavior", ErrNotConfigured)
	}
	if len(events) == 0 {
		return empty, nil
	}
	if len(events) > behavior.MaxBatchSize {
		return empty, fmt.Errorf("%w: events exceeds maximum batch size", behavior.ErrInvalid)
	}
	sc, err := e.EventSchemaForScope(ctx, scope)
	if err != nil {
		return empty, err
	}
	now := e.now().UTC().Truncate(time.Microsecond)
	type validEntry struct {
		in   behavior.EventInput
		val  behavior.Event
		rule behavior.EventRule
	}
	validEntries := make([]validEntry, 0, len(events))
	rejected := []client.BatchRejection{}
	for i, ev := range events {
		ev.Scope = scope
		val, err := behavior.Validate(ev)
		if err != nil {
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    "invalid_request",
				Message: err.Error(),
			})
			continue
		}
		rule, err := sc.CheckIngest(val.Event, isBrowserIngest)
		if err != nil {
			code := "invalid_request"
			if errors.Is(err, behavior.ErrForbidden) {
				code = "forbidden"
			}
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    code,
				Message: err.Error(),
			})
			continue
		}
		if val.OccurredAt.IsZero() {
			val.OccurredAt = now
		}
		validEntries = append(validEntries, validEntry{in: ev, val: val, rule: rule})
	}
	if len(validEntries) == 0 {
		return client.EventBatchResult{
			Accepted: 0,
			Rejected: rejected,
			Events:   []behavior.Event{},
		}, fmt.Errorf("%w: all events in batch were rejected", behavior.ErrInvalid)
	}

	stored := make([]behavior.Event, len(validEntries))
	var pgIndices []int
	var pgInputs []behavior.EventInput
	var actRows []activity.Row
	var rsRows []activity.SignedInRow

	for i, entry := range validEntries {
		if e.activityWriter != nil {
			ev := entry.val
			ev.ID = newEventUUID()
			if row, rule, ok := activity.FromValidatedEventWithSchema(sc, ev, ev.OccurredAt); ok {
				actRows = append(actRows, row)
				if e.readingState != nil && rule.ExtractReadingState && ev.UserID != "" {
					if uid, err := uuid.Parse(ev.UserID); err == nil && uid != uuid.Nil {
						rsRows = append(rsRows, activity.SignedInRow{Scope: scope, UserID: uid, Row: row})
					}
				}
				stored[i] = ev
				continue
			}
		}
		pgIndices = append(pgIndices, i)
		pgInputs = append(pgInputs, entry.in)
	}

	if len(pgInputs) > 0 {
		if e.behavior == nil {
			return empty, fmt.Errorf("%w: behavior", ErrNotConfigured)
		}
		var (
			pgStored []behavior.Event
			err      error
		)
		if len(pgInputs) == 1 && len(events) == 1 {
			var one behavior.Event
			one, err = e.behavior.Record(ctx, pgInputs[0])
			if err == nil {
				pgStored = []behavior.Event{one}
			}
		} else {
			pgStored, err = e.behavior.RecordBatch(ctx, pgInputs)
		}
		if err != nil {
			return empty, err
		}
		for k, idx := range pgIndices {
			if k < len(pgStored) {
				stored[idx] = pgStored[k]
			}
			// If ActivityWriter is nil but ReadingStateExtractor is wired, still
			// feed signed-in events with ExtractReadingState into reading_state.
			if e.activityWriter == nil && e.readingState != nil && validEntries[idx].rule.ExtractReadingState && validEntries[idx].val.UserID != "" {
				if uid, uerr := uuid.Parse(validEntries[idx].val.UserID); uerr == nil && uid != uuid.Nil {
					if row, _, ok := activity.FromValidatedEventWithSchema(sc, validEntries[idx].val, validEntries[idx].val.OccurredAt); ok {
						rsRows = append(rsRows, activity.SignedInRow{Scope: scope, UserID: uid, Row: row})
					}
				}
			}
		}
	}
	if len(actRows) > 0 {
		e.activityWriter.Add(scope, actRows...)
	}
	if len(rsRows) > 0 {
		e.readingState.RecordSignedInBatch(rsRows)
	}

	return client.EventBatchResult{
		Accepted: len(stored),
		Rejected: rejected,
		Events:   stored,
	}, nil
}

func newEventUUID() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.NewString()
}

func (b *scopedBackend) Identify(ctx context.Context, anonymousID, userID string) (int64, error) {
	if b.engine.behavior == nil {
		return 0, fmt.Errorf("%w: behavior", ErrNotConfigured)
	}
	return b.engine.behavior.Identify(ctx, b.scope, userID, anonymousID)
}

func (b *scopedBackend) ListEvents(ctx context.Context, opts behavior.ListEventsOptions) (behavior.EventPage, error) {
	if b.engine.activityEvents != nil {
		links, err := b.listVisitorLinksForUser(ctx, opts.UserID)
		if err != nil {
			return behavior.EventPage{Items: []behavior.Event{}}, err
		}
		page, err := b.engine.activityEvents.ListEvents(ctx, b.scope, opts, links)
		if err != nil {
			return behavior.EventPage{Items: []behavior.Event{}}, err
		}
		if page.Items == nil {
			page.Items = []behavior.Event{}
		}
		return page, nil
	}
	if b.engine.behavior == nil {
		return behavior.EventPage{Items: []behavior.Event{}}, fmt.Errorf("%w: behavior", ErrNotConfigured)
	}
	page, err := b.engine.behavior.ListEventsPage(ctx, b.scope, opts)
	if err != nil {
		return behavior.EventPage{Items: []behavior.Event{}}, err
	}
	if page.Items == nil {
		page.Items = []behavior.Event{}
	}
	return page, nil
}

func (b *scopedBackend) GetEventSchema(ctx context.Context) (behavior.SchemaSpec, error) {
	if b.engine.eventRegistry == nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, fmt.Errorf("%w: event_schema", ErrNotConfigured)
	}
	return b.engine.eventRegistry.GetSpec(ctx, b.scope)
}

func (b *scopedBackend) RegisterEventSchema(ctx context.Context, rules []behavior.EventRule) (behavior.SchemaSpec, error) {
	if b.engine.eventRegistry == nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, fmt.Errorf("%w: event_schema", ErrNotConfigured)
	}
	return b.engine.eventRegistry.UpsertRules(ctx, b.scope, rules...)
}

func (b *scopedBackend) PutEventSchema(ctx context.Context, spec behavior.SchemaSpec) (behavior.SchemaSpec, error) {
	if b.engine.eventRegistry == nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, fmt.Errorf("%w: event_schema", ErrNotConfigured)
	}
	return b.engine.eventRegistry.PutSpec(ctx, b.scope, spec)
}

func (b *scopedBackend) ProfileSummary(ctx context.Context, userID string, opts client.ProfileSummaryOptions) (behavior.UserSummary, error) {
	if b.engine.behavior == nil && b.engine.activityEvents == nil {
		return behavior.UserSummary{}, fmt.Errorf("%w: behavior", ErrNotConfigured)
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return behavior.UserSummary{}, err
	}
	limit := opts.Limit
	if limit < 0 || limit > behavior.MaxListLimit {
		return behavior.UserSummary{}, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxListLimit)
	}
	if limit == 0 {
		limit = 20
	}
	system := strings.TrimSpace(opts.SubjectSystem)

	if b.engine.activityEvents != nil {
		links, err := b.listVisitorLinksForUser(ctx, uid)
		if err != nil {
			return behavior.UserSummary{}, err
		}
		page, err := b.engine.activityEvents.ListEvents(ctx, b.scope, behavior.ListEventsOptions{
			UserID:        uid,
			SubjectSystem: system,
			Events:        opts.Events,
			Limit:         behavior.MaxListLimit,
		}, links)
		if err != nil {
			return behavior.UserSummary{}, err
		}
		return summarizeUserEvents(b.scope, uid, page.Items, limit), nil
	}

	events, err := b.engine.behavior.ListByUser(ctx, b.scope, uid, behavior.ListOptions{
		Kinds:         opts.Events,
		SubjectSystem: system,
		Limit:         behavior.MaxListLimit,
	})
	if err != nil {
		return behavior.UserSummary{}, err
	}
	return summarizeUserEvents(b.scope, uid, events, limit), nil
}

func summarizeUserEvents(scope, userID string, events []behavior.Event, recentLimit int) behavior.UserSummary {
	eventCounts := make(map[behavior.Kind]int64)
	var lastAt *time.Time
	type subjKey struct {
		sys, typ, id string
	}
	bySubj := make(map[subjKey]*behavior.RecentSubject)
	for _, ev := range events {
		eventCounts[ev.Event]++
		if lastAt == nil || ev.OccurredAt.After(*lastAt) {
			t := ev.OccurredAt.UTC()
			lastAt = &t
		}
		if ev.Subject == nil {
			continue
		}
		sk := subjKey{sys: ev.Subject.System, typ: ev.Subject.Type, id: ev.Subject.ID}
		rs, ok := bySubj[sk]
		if !ok {
			var lv *float64
			if ev.Value != nil {
				v := *ev.Value
				lv = &v
			}
			bySubj[sk] = &behavior.RecentSubject{
				Subject:        *ev.Subject,
				LastEvent:      ev.Event,
				LastValue:      lv,
				EventCount:     1,
				LastOccurredAt: ev.OccurredAt.UTC(),
			}
			continue
		}
		rs.EventCount++
		if ev.OccurredAt.After(rs.LastOccurredAt) {
			rs.LastOccurredAt = ev.OccurredAt.UTC()
			rs.LastEvent = ev.Event
			if ev.Value != nil {
				v := *ev.Value
				rs.LastValue = &v
			} else {
				rs.LastValue = nil
			}
		}
	}
	recent := make([]behavior.RecentSubject, 0, len(bySubj))
	for _, rs := range bySubj {
		recent = append(recent, *rs)
	}
	sort.Slice(recent, func(i, j int) bool {
		if !recent[i].LastOccurredAt.Equal(recent[j].LastOccurredAt) {
			return recent[i].LastOccurredAt.After(recent[j].LastOccurredAt)
		}
		if recent[i].Subject.System != recent[j].Subject.System {
			return recent[i].Subject.System < recent[j].Subject.System
		}
		if recent[i].Subject.Type != recent[j].Subject.Type {
			return recent[i].Subject.Type < recent[j].Subject.Type
		}
		return recent[i].Subject.ID < recent[j].Subject.ID
	})
	if recentLimit > 0 && len(recent) > recentLimit {
		recent = recent[:recentLimit]
	}
	return behavior.UserSummary{
		Scope:          scope,
		UserID:         userID,
		TotalEvents:    int64(len(events)),
		EventCounts:    eventCounts,
		RecentSubjects: recent,
		LastOccurredAt: lastAt,
	}
}

func (b *scopedBackend) SearchNoResults(ctx context.Context, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error) {
	if b.engine.activityEvents != nil {
		summary, err := b.engine.activityEvents.SearchAnalytics(ctx, b.scope, opts)
		if err != nil {
			return nil, err
		}
		if summary.TopNoResultQueries == nil {
			return []behavior.NoResultQuery{}, nil
		}
		return summary.TopNoResultQueries, nil
	}
	sa, ok := b.engine.behavior.(SearchAnalyticsStore)
	if !ok || sa == nil {
		return nil, fmt.Errorf("%w: search_analytics", ErrNotConfigured)
	}
	return sa.SearchNoResults(ctx, b.scope, opts)
}

func (b *scopedBackend) SearchAnalytics(ctx context.Context, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	return b.engine.SearchAnalytics(ctx, b.scope, opts)
}

func (b *scopedBackend) EventUsage(ctx context.Context, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	return b.engine.EventUsage(ctx, b.scope, opts)
}

func (b *scopedBackend) RecordFeedback(ctx context.Context, req feedback.Input) (feedback.Answer, error) {
	if b.engine.feedback == nil {
		return feedback.Answer{}, fmt.Errorf("%w: feedback", ErrNotConfigured)
	}
	if strings.TrimSpace(req.Producer) == "" {
		req.Producer = feedback.ProducerCustomer
	}
	return b.engine.feedback.Record(ctx, b.scope, req)
}

func (b *scopedBackend) ListFeedback(ctx context.Context, opts feedback.ListOptions) (feedback.Page, error) {
	if b.engine.feedback == nil {
		return feedback.Page{}, fmt.Errorf("%w: feedback", ErrNotConfigured)
	}
	page, err := b.engine.feedback.List(ctx, b.scope, opts)
	if err != nil {
		return feedback.Page{}, err
	}
	if page.Answers == nil {
		page.Answers = []feedback.Answer{}
	}
	return page, nil
}

type savedFunnelGetter interface {
	GetFunnel(ctx context.Context, scope, slug string) (journey.FunnelDefinition, error)
}

func (b *scopedBackend) EvaluateFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	params.Scope = b.scope
	if b.engine.activityEvents != nil {
		var savedSlug, savedName string
		if params.Slug != "" {
			if len(params.Steps) > 0 {
				return journey.EvaluatedFunnel{}, fmt.Errorf("%w: specify either slug or inline steps, not both", journey.ErrInvalid)
			}
			getter, ok := b.engine.journeyFun.(savedFunnelGetter)
			if !ok || getter == nil {
				return journey.EvaluatedFunnel{}, fmt.Errorf("%w: journey_funnels", ErrNotConfigured)
			}
			def, err := getter.GetFunnel(ctx, b.scope, params.Slug)
			if err != nil {
				return journey.EvaluatedFunnel{}, err
			}
			savedSlug = def.Slug
			savedName = def.Name
			params.Slug = ""
			params.Steps = def.Steps
			if params.WindowSeconds == 0 {
				params.WindowSeconds = def.WindowSeconds
			}
		}
		links, err := b.listVisitorLinks(ctx)
		if err != nil {
			return journey.EvaluatedFunnel{}, err
		}
		res, err := b.engine.activityEvents.EvaluateFunnel(ctx, params, links)
		if err != nil {
			return journey.EvaluatedFunnel{}, err
		}
		if savedSlug != "" {
			res.Slug = savedSlug
			res.Name = savedName
		}
		return res, nil
	}
	if b.engine.journeyFun == nil {
		return journey.EvaluatedFunnel{}, fmt.Errorf("%w: journey_funnels", ErrNotConfigured)
	}
	return b.engine.journeyFun.EvaluateFunnel(ctx, params)
}

func (b *scopedBackend) ListPolls(ctx context.Context, viewer polls.ViewerRef, params client.PollListParams) (polls.QuestionPage, error) {
	if b.engine.polls == nil {
		return polls.QuestionPage{Items: []polls.Question{}}, fmt.Errorf("%w: polls", ErrNotConfigured)
	}
	page, err := b.engine.polls.ListQuestions(ctx, polls.ListQuestionsOptions{
		Scope:           b.scope,
		Language:        params.Language,
		Subject:         params.Subject,
		Viewer:          viewer,
		IncludeClosed:   params.IncludeClosed,
		IncludeInactive: params.IncludeInactive,
		Limit:           params.Limit,
		Cursor:          params.Cursor,
	})
	if err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, err
	}
	if page.Items == nil {
		page.Items = []polls.Question{}
	}
	return page, nil
}

func (b *scopedBackend) GetPoll(ctx context.Context, pollID string, viewer polls.ViewerRef) (polls.Question, error) {
	if b.engine.polls == nil {
		return polls.Question{}, fmt.Errorf("%w: polls", ErrNotConfigured)
	}
	q, err := b.engine.polls.GetQuestion(ctx, b.scope, pollID, viewer)
	if err != nil {
		return polls.Question{}, err
	}
	now := b.engine.now().UTC()
	if (!q.IsActive && q.ClosesAt == nil) || q.LiveAt.After(now) {
		return polls.Question{}, polls.ErrNotFound
	}
	return q, nil
}

func (b *scopedBackend) VotePoll(ctx context.Context, pollID string, optionIDs []string, viewer polls.ViewerRef) (polls.Question, error) {
	if b.engine.polls == nil {
		return polls.Question{}, fmt.Errorf("%w: polls", ErrNotConfigured)
	}
	in := polls.VoteInput{
		Scope:      b.scope,
		QuestionID: pollID,
		OptionIDs:  optionIDs,
	}
	if uid := strings.TrimSpace(viewer.UserID); uid != "" {
		in.UserID = uid
	} else {
		in.AnonymousID = strings.TrimSpace(viewer.AnonymousID)
	}
	return b.engine.polls.Vote(ctx, in)
}

func (b *scopedBackend) CreatePoll(ctx context.Context, req polls.CreateQuestionInput) (polls.Question, error) {
	if b.engine.pollsAdmin == nil {
		return polls.Question{}, fmt.Errorf("%w: polls_admin", ErrNotConfigured)
	}
	req.Scope = b.scope
	return b.engine.pollsAdmin.CreateQuestion(ctx, req)
}

func (b *scopedBackend) ClosePoll(ctx context.Context, pollID string) (polls.Question, error) {
	if b.engine.pollsAdmin == nil {
		return polls.Question{}, fmt.Errorf("%w: polls_admin", ErrNotConfigured)
	}
	return b.engine.pollsAdmin.CloseQuestion(ctx, b.scope, pollID)
}

func (b *scopedBackend) UpsertCatalogItems(ctx context.Context, items []catalog.Item) (client.BatchResult, error) {
	empty := client.BatchResult{Rejected: []client.BatchRejection{}}
	if b.engine.catalog == nil {
		return empty, fmt.Errorf("%w: catalog", ErrNotConfigured)
	}
	if len(items) == 0 {
		return empty, nil
	}
	if len(items) > catalog.MaxBatchSize {
		return empty, fmt.Errorf("%w: items exceeds maximum batch size", catalog.ErrInvalid)
	}
	validItems := make([]catalog.Item, 0, len(items))
	rejected := []client.BatchRejection{}
	for i, item := range items {
		v, err := catalog.ValidateItem(item)
		if err != nil {
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    "invalid_request",
				Message: err.Error(),
			})
			continue
		}
		validItems = append(validItems, v)
	}
	if len(validItems) == 0 {
		return client.BatchResult{
			Accepted: 0,
			Rejected: rejected,
		}, fmt.Errorf("%w: all items in batch were rejected", catalog.ErrInvalid)
	}
	if err := b.engine.catalog.Upsert(ctx, b.scope, validItems...); err != nil {
		return empty, err
	}
	b.engine.invalidateDiscoveryCache(b.scope)
	return client.BatchResult{
		Accepted: len(validItems),
		Rejected: rejected,
	}, nil
}

func (b *scopedBackend) DeleteCatalogItems(ctx context.Context, refs []catalog.DeleteRef) (client.BatchResult, error) {
	empty := client.BatchResult{Rejected: []client.BatchRejection{}}
	if b.engine.catalog == nil {
		return empty, fmt.Errorf("%w: catalog", ErrNotConfigured)
	}
	if len(refs) == 0 {
		return empty, nil
	}
	if len(refs) > catalog.MaxBatchSize {
		return empty, fmt.Errorf("%w: refs exceeds maximum batch size", catalog.ErrInvalid)
	}
	validRefs := make([]catalog.DeleteRef, 0, len(refs))
	rejected := []client.BatchRejection{}
	for i, ref := range refs {
		v, err := catalog.ValidateDeleteRef(ref)
		if err != nil {
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    "invalid_request",
				Message: err.Error(),
			})
			continue
		}
		validRefs = append(validRefs, v)
	}
	if len(validRefs) == 0 {
		return client.BatchResult{
			Accepted: 0,
			Rejected: rejected,
		}, fmt.Errorf("%w: all refs in batch were rejected", catalog.ErrInvalid)
	}
	if err := b.engine.catalog.Delete(ctx, b.scope, validRefs...); err != nil {
		return empty, err
	}
	b.engine.invalidateDiscoveryCache(b.scope)
	return client.BatchResult{
		Accepted: len(validRefs),
		Rejected: rejected,
	}, nil
}

func (b *scopedBackend) UnpublishCatalogItems(ctx context.Context, refs []catalog.DeleteRef) (client.BatchResult, error) {
	empty := client.BatchResult{Rejected: []client.BatchRejection{}}
	if b.engine.catalog == nil {
		return empty, fmt.Errorf("%w: catalog", ErrNotConfigured)
	}
	if len(refs) == 0 {
		return empty, nil
	}
	if len(refs) > catalog.MaxBatchSize {
		return empty, fmt.Errorf("%w: refs exceeds maximum batch size", catalog.ErrInvalid)
	}
	validRefs := make([]catalog.DeleteRef, 0, len(refs))
	rejected := []client.BatchRejection{}
	for i, ref := range refs {
		v, err := catalog.ValidateDeleteRef(ref)
		if err != nil {
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    "invalid_request",
				Message: err.Error(),
			})
			continue
		}
		validRefs = append(validRefs, v)
	}
	if len(validRefs) == 0 {
		return client.BatchResult{
			Accepted: 0,
			Rejected: rejected,
		}, fmt.Errorf("%w: all refs in batch were rejected", catalog.ErrInvalid)
	}
	if lc, ok := b.engine.catalog.(catalog.LifecycleStore); ok {
		if err := lc.SetActive(ctx, b.scope, false, validRefs...); err != nil {
			return empty, err
		}
	} else if err := b.engine.catalog.Delete(ctx, b.scope, validRefs...); err != nil {
		return empty, err
	}
	b.engine.invalidateDiscoveryCache(b.scope)
	return client.BatchResult{
		Accepted: len(validRefs),
		Rejected: rejected,
	}, nil
}

func (b *scopedBackend) DeleteCatalogItem(ctx context.Context, ref catalog.DeleteRef) error {
	if b.engine.catalog == nil {
		return fmt.Errorf("%w: catalog", ErrNotConfigured)
	}
	v, err := catalog.ValidateDeleteRef(ref)
	if err != nil {
		return err
	}
	if err := b.engine.catalog.Delete(ctx, b.scope, v); err != nil {
		return err
	}
	b.engine.invalidateDiscoveryCache(b.scope)
	return nil
}

func (b *scopedBackend) UnpublishCatalogItem(ctx context.Context, ref catalog.DeleteRef) error {
	if b.engine.catalog == nil {
		return fmt.Errorf("%w: catalog", ErrNotConfigured)
	}
	v, err := catalog.ValidateDeleteRef(ref)
	if err != nil {
		return err
	}
	if lc, ok := b.engine.catalog.(catalog.LifecycleStore); ok {
		if err := lc.SetActive(ctx, b.scope, false, v); err != nil {
			return err
		}
		b.engine.invalidateDiscoveryCache(b.scope)
		return nil
	}
	if err := b.engine.catalog.Delete(ctx, b.scope, v); err != nil {
		return err
	}
	b.engine.invalidateDiscoveryCache(b.scope)
	return nil
}

func (b *scopedBackend) Rankings(ctx context.Context, query recommend.RankingsQuery) (recommend.RankingsResult, error) {
	if b.engine.recommend == nil {
		return recommend.RankingsResult{}, fmt.Errorf("%w: intelligence", ErrNotConfigured)
	}
	res, err := b.engine.recommend.Rankings(ctx, b.scope, query)
	if err != nil {
		return recommend.RankingsResult{}, err
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	return res, nil
}

func (b *scopedBackend) Recommend(ctx context.Context, query recommend.RecommendQuery) (recommend.RecommendResult, error) {
	if b.engine.recommend == nil {
		return recommend.RecommendResult{}, fmt.Errorf("%w: intelligence", ErrNotConfigured)
	}
	res, err := b.engine.recommend.Recommend(ctx, b.scope, query)
	if err != nil {
		return recommend.RecommendResult{}, err
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	return res, nil
}

func (b *scopedBackend) Search(ctx context.Context, query recommend.SearchQuery) (recommend.SearchResult, error) {
	if b.engine.recommend == nil {
		return recommend.SearchResult{}, fmt.Errorf("%w: intelligence", ErrNotConfigured)
	}
	res, err := b.engine.recommend.Search(ctx, b.scope, query)
	if err != nil {
		return recommend.SearchResult{}, err
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	if b.engine.activityWriter != nil && strings.TrimSpace(query.Query) != "" {
		b.engine.activityWriter.Add(b.scope, buildSearchActivityRow(b.scope, query, res, b.engine.now().UTC()))
	}
	return res, nil
}

func (b *scopedBackend) Similar(ctx context.Context, query recommend.SimilarQuery) (recommend.SimilarResult, error) {
	if b.engine.recommend == nil {
		return recommend.SimilarResult{}, fmt.Errorf("%w: intelligence", ErrNotConfigured)
	}
	res, err := b.engine.recommend.Similar(ctx, b.scope, query)
	if err != nil {
		return recommend.SimilarResult{}, err
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	return res, nil
}

func buildSearchActivityRow(scope string, q recommend.SearchQuery, res recommend.SearchResult, now time.Time) activity.Row {
	var visitorHash []byte
	if tok := strings.TrimSpace(q.AnonymousID); tok != "" {
		visitorHash = behavior.HashVisitor(scope, tok)
	}
	subject := activity.SubjectUUID(scope, q.UserID, visitorHash)
	access := activity.AccessAnonymous
	if strings.TrimSpace(q.UserID) != "" {
		access = activity.AccessAccount
	}
	at := res.GeneratedAt.UTC()
	if at.IsZero() {
		at = now.UTC()
	}
	results := make([]uuid.UUID, 0, len(res.Items))
	for _, it := range res.Items {
		if id := activity.ContentUUID(scope, it.Type, it.ID); id != uuid.Nil {
			results = append(results, id)
		}
	}
	rc := len(res.Items)
	return activity.Row{
		Subject:    subject,
		At:         at,
		Action:     activity.ActionSearch,
		Language:   strings.ToLower(strings.TrimSpace(q.Language)),
		Access:     access,
		RequestID:  activity.RequestUUID(res.RequestID),
		Surface:    strings.TrimSpace(q.Surface),
		Query:      strings.TrimSpace(q.Query),
		Results:    results,
		EventID:    newEventUUID(),
		Event:      string(behavior.KindSearchPerformed),
		Signal:     string(behavior.SignalSearch),
		Properties: activity.EncodeEventProperties(nil, activity.EventMeta{ResultCount: &rc}),
	}
}

func (b *scopedBackend) RecordDeliverabilityEvents(ctx context.Context, events []client.DeliverabilityEvent) (client.DeliverabilityIngestResult, error) {
	if b.engine.deliverability == nil {
		return client.DeliverabilityIngestResult{}, fmt.Errorf("%w: deliverability", ErrNotConfigured)
	}
	return b.engine.deliverability.RecordDeliverabilityEvents(ctx, b.scope, events)
}

func (b *scopedBackend) ListSuppressions(ctx context.Context, opts client.ListSuppressionsOptions) ([]client.Suppression, error) {
	if b.engine.deliverability == nil {
		return nil, fmt.Errorf("%w: deliverability", ErrNotConfigured)
	}
	items, err := b.engine.deliverability.ListSuppressions(ctx, b.scope, opts)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []client.Suppression{}
	}
	return items, nil
}

func (b *scopedBackend) LiftSuppression(ctx context.Context, req client.LiftSuppressionRequest) (int64, error) {
	if b.engine.deliverability == nil {
		return 0, fmt.Errorf("%w: deliverability", ErrNotConfigured)
	}
	return b.engine.deliverability.LiftSuppression(ctx, b.scope, req)
}
