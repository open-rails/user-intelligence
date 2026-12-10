package embedded

import (
	"context"
	"fmt"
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
	if b.engine.pool != nil {
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return b.engine.pool.Ping(pingCtx)
	}
	return nil
}

func (b *scopedBackend) UpsertProfile(ctx context.Context, profile client.ProfileUpsert) (profiles.Profile, error) {
	if b.engine.profiles == nil {
		return profiles.Profile{}, fmt.Errorf("%w: profiles", ErrNotConfigured)
	}
	userID, err := profiles.ValidateUserID(profile.UserID)
	if err != nil {
		return profiles.Profile{}, err
	}
	var p profiles.Profile
	if profile.Traits != nil || (profile.Billing == nil && profile.Consent == nil && strings.TrimSpace(profile.Timezone) == "") {
		p, err = b.engine.profiles.UpsertTraits(ctx, b.scope, userID, profile.Traits)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if profile.Billing != nil {
		p, err = b.engine.profiles.UpdateBilling(ctx, b.scope, userID, *profile.Billing)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if profile.Consent != nil {
		p, err = b.engine.profiles.SetConsent(ctx, b.scope, userID, *profile.Consent)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if tz := strings.TrimSpace(profile.Timezone); tz != "" {
		tzStore, ok := b.engine.profiles.(ProfileTimezoneStore)
		if !ok {
			return profiles.Profile{}, fmt.Errorf("%w: profiles_timezone", ErrNotConfigured)
		}
		p, err = tzStore.SetTimezone(ctx, b.scope, userID, tz)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	return p, nil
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
	if b.engine.pool != nil {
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

func (b *scopedBackend) RecordEvents(ctx context.Context, events []behavior.EventInput) (client.EventBatchResult, error) {
	empty := client.EventBatchResult{Rejected: []client.BatchRejection{}, Events: []behavior.Event{}}
	if b.engine.behavior == nil && b.engine.activityWriter == nil {
		return empty, fmt.Errorf("%w: behavior", ErrNotConfigured)
	}
	if len(events) == 0 {
		return empty, nil
	}
	if len(events) > behavior.MaxBatchSize {
		return empty, fmt.Errorf("%w: events exceeds maximum batch size", behavior.ErrInvalid)
	}
	now := b.engine.now().UTC().Truncate(time.Microsecond)
	type validEntry struct {
		in  behavior.EventInput
		val behavior.Event
	}
	validEntries := make([]validEntry, 0, len(events))
	rejected := []client.BatchRejection{}
	for i, ev := range events {
		ev.Scope = b.scope
		val, err := behavior.Validate(ev)
		if err != nil {
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    "invalid_request",
				Message: err.Error(),
			})
			continue
		}
		if val.OccurredAt.IsZero() {
			val.OccurredAt = now
		}
		validEntries = append(validEntries, validEntry{in: ev, val: val})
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
		if b.engine.activityWriter != nil && activity.IsContentActivity(entry.val.Event) {
			in := entry.in
			in.Scope = entry.val.Scope
			in.UserID = entry.val.UserID
			in.VisitorHash = entry.val.VisitorHash
			in.Properties = entry.val.Properties
			in.OccurredAt = entry.val.OccurredAt
			if row, ok := activity.FromBehaviorEvent(in, entry.val.OccurredAt); ok {
				actRows = append(actRows, row)
				if b.engine.readingState != nil && entry.val.UserID != "" {
					if uid, err := uuid.Parse(entry.val.UserID); err == nil && uid != uuid.Nil {
						rsRows = append(rsRows, activity.SignedInRow{Scope: b.scope, UserID: uid, Row: row})
					}
				}
				ev := entry.val
				ev.ID = newEventUUID()
				stored[i] = ev
				continue
			}
		}
		pgIndices = append(pgIndices, i)
		pgInputs = append(pgInputs, entry.in)
	}
	if len(actRows) > 0 {
		b.engine.activityWriter.Add(b.scope, actRows...)
	}

	if len(pgInputs) > 0 {
		if b.engine.behavior == nil {
			return empty, fmt.Errorf("%w: behavior", ErrNotConfigured)
		}
		var (
			pgStored []behavior.Event
			err      error
		)
		if len(pgInputs) == 1 && len(events) == 1 {
			var one behavior.Event
			one, err = b.engine.behavior.Record(ctx, pgInputs[0])
			if err == nil {
				pgStored = []behavior.Event{one}
			}
		} else {
			pgStored, err = b.engine.behavior.RecordBatch(ctx, pgInputs)
		}
		if err != nil {
			return empty, err
		}
		for k, idx := range pgIndices {
			if k < len(pgStored) {
				stored[idx] = pgStored[k]
			}
			// If ActivityWriter is nil but ReadingStateExtractor is wired, still
			// feed signed-in content activity into reading_state.
			if b.engine.activityWriter == nil && b.engine.readingState != nil && activity.IsContentActivity(validEntries[idx].val.Event) && validEntries[idx].val.UserID != "" {
				if uid, uerr := uuid.Parse(validEntries[idx].val.UserID); uerr == nil && uid != uuid.Nil {
					in := validEntries[idx].in
					in.Scope = validEntries[idx].val.Scope
					in.UserID = validEntries[idx].val.UserID
					in.VisitorHash = validEntries[idx].val.VisitorHash
					in.Properties = validEntries[idx].val.Properties
					in.OccurredAt = validEntries[idx].val.OccurredAt
					if row, ok := activity.FromBehaviorEvent(in, validEntries[idx].val.OccurredAt); ok {
						rsRows = append(rsRows, activity.SignedInRow{Scope: b.scope, UserID: uid, Row: row})
					}
				}
			}
		}
	}
	if len(rsRows) > 0 {
		b.engine.readingState.RecordSignedInBatch(rsRows)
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

func (b *scopedBackend) ProfileSummary(ctx context.Context, userID string, opts client.ProfileSummaryOptions) (behavior.UserSummary, error) {
	if b.engine.behavior == nil {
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

	recent, err := b.engine.behavior.RecentSubjects(ctx, b.scope, uid, system, opts.Events, limit)
	if err != nil {
		return behavior.UserSummary{}, err
	}
	if recent == nil {
		recent = []behavior.RecentSubject{}
	}

	events, err := b.engine.behavior.ListByUser(ctx, b.scope, uid, behavior.ListOptions{
		Kinds:         opts.Events,
		SubjectSystem: system,
		Limit:         behavior.MaxListLimit,
	})
	if err != nil {
		return behavior.UserSummary{}, err
	}

	eventCounts := make(map[behavior.Kind]int64)
	var lastAt *time.Time
	for _, ev := range events {
		eventCounts[ev.Event]++
		if lastAt == nil || ev.OccurredAt.After(*lastAt) {
			t := ev.OccurredAt.UTC()
			lastAt = &t
		}
	}
	return behavior.UserSummary{
		Scope:          b.scope,
		UserID:         uid,
		TotalEvents:    int64(len(events)),
		EventCounts:    eventCounts,
		RecentSubjects: recent,
		LastOccurredAt: lastAt,
	}, nil
}

func (b *scopedBackend) SearchNoResults(ctx context.Context, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error) {
	sa, ok := b.engine.behavior.(SearchAnalyticsStore)
	if !ok || sa == nil {
		return nil, fmt.Errorf("%w: search_analytics", ErrNotConfigured)
	}
	return sa.SearchNoResults(ctx, b.scope, opts)
}

func (b *scopedBackend) SearchAnalytics(ctx context.Context, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	sa, ok := b.engine.behavior.(SearchAnalyticsStore)
	if !ok || sa == nil {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("%w: search_analytics", ErrNotConfigured)
	}
	return sa.SearchAnalytics(ctx, b.scope, opts)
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

func (b *scopedBackend) EvaluateFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	if b.engine.journeyFun == nil {
		return journey.EvaluatedFunnel{}, fmt.Errorf("%w: journey_funnels", ErrNotConfigured)
	}
	params.Scope = b.scope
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
	return b.engine.catalog.Delete(ctx, b.scope, v)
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
		return lc.SetActive(ctx, b.scope, false, v)
	}
	return b.engine.catalog.Delete(ctx, b.scope, v)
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
	if b.engine.activityWriter != nil {
		b.engine.activityWriter.Add(b.scope, buildSearchActivityRow(b.scope, query, res, b.engine.now().UTC()))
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
	return activity.Row{
		Subject:   subject,
		At:        at,
		Action:    activity.ActionSearch,
		Language:  strings.ToLower(strings.TrimSpace(q.Language)),
		Access:    access,
		RequestID: activity.RequestUUID(res.RequestID),
		Surface:   strings.TrimSpace(q.Surface),
		Query:     strings.TrimSpace(q.Query),
		Results:   results,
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
