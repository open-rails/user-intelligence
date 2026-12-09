package embedded

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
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
		return b.engine.eraser.EraseUser(ctx, b.scope, uid)
	}
	// Non-pool mode (e.g. unit tests with injected in-memory stores):
	// invoke EraseUser on every unique configured store implementing UserEraser.
	seen := map[any]struct{}{}
	for _, candidate := range []any{
		b.engine.profiles,
		b.engine.behavior,
		b.engine.journey,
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
		if eraser, ok := candidate.(UserEraser); ok {
			if err := eraser.EraseUser(ctx, b.scope, uid); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *scopedBackend) RecordBehavior(ctx context.Context, events []behavior.EventInput) ([]behavior.Event, error) {
	if b.engine.behavior == nil {
		return nil, fmt.Errorf("%w: behavior", ErrNotConfigured)
	}
	if len(events) == 0 {
		return []behavior.Event{}, nil
	}
	inputs := make([]behavior.EventInput, len(events))
	for i, ev := range events {
		ev.Scope = b.scope
		inputs[i] = ev
	}
	if len(inputs) == 1 {
		stored, err := b.engine.behavior.Record(ctx, inputs[0])
		if err != nil {
			return nil, err
		}
		return []behavior.Event{stored}, nil
	}
	return b.engine.behavior.RecordBatch(ctx, inputs)
}

func (b *scopedBackend) IdentifyBehavior(ctx context.Context, visitorToken, userID string) (int64, error) {
	if b.engine.behavior == nil {
		return 0, fmt.Errorf("%w: behavior", ErrNotConfigured)
	}
	return b.engine.behavior.Identify(ctx, b.scope, userID, visitorToken)
}

type behaviorCursor struct {
	Before time.Time `json:"before"`
}

func (b *scopedBackend) ListUserBehavior(ctx context.Context, userID string, opts client.BehaviorListOptions) (client.BehaviorPage, error) {
	if b.engine.behavior == nil {
		return client.BehaviorPage{}, fmt.Errorf("%w: behavior", ErrNotConfigured)
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return client.BehaviorPage{}, err
	}
	listOpts := behavior.ListOptions{
		Kinds:         opts.Kinds,
		SubjectSystem: strings.TrimSpace(opts.SubjectSystem),
		SubjectType:   strings.TrimSpace(opts.SubjectType),
		Surface:       strings.TrimSpace(opts.Surface),
		Since:         opts.Since,
		Before:        opts.Before,
	}
	if cur := strings.TrimSpace(opts.Cursor); cur != "" {
		if t, perr := time.Parse(time.RFC3339Nano, cur); perr == nil {
			listOpts.Before = t.UTC()
		} else {
			rawCur, berr := base64.RawURLEncoding.DecodeString(cur)
			var bc behaviorCursor
			if berr != nil || json.Unmarshal(rawCur, &bc) != nil || bc.Before.IsZero() {
				return client.BehaviorPage{}, fmt.Errorf("%w: invalid cursor", behavior.ErrInvalid)
			}
			listOpts.Before = bc.Before.UTC()
		}
	}
	limit := opts.Limit
	if limit < 0 || limit > behavior.MaxListLimit {
		return client.BehaviorPage{}, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxListLimit)
	}
	if limit == 0 {
		limit = behavior.DefaultListLimit
	}

	fetchLimit := limit
	hasProbe := limit < behavior.MaxListLimit
	if hasProbe {
		fetchLimit = limit + 1
	}
	listOpts.Limit = fetchLimit

	events, err := b.engine.behavior.ListByUser(ctx, b.scope, uid, listOpts)
	if err != nil {
		return client.BehaviorPage{}, err
	}
	if events == nil {
		events = []behavior.Event{}
	}
	var nextCursor string
	if hasProbe && len(events) > limit {
		events = events[:limit]
		last := events[limit-1]
		raw, _ := json.Marshal(behaviorCursor{Before: last.OccurredAt.UTC()})
		nextCursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	return client.BehaviorPage{
		Events:     events,
		NextCursor: nextCursor,
	}, nil
}

func (b *scopedBackend) UserBehaviorSummary(ctx context.Context, userID string, opts client.BehaviorSummaryOptions) (behavior.UserSummary, error) {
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

	recent, err := b.engine.behavior.RecentSubjects(ctx, b.scope, uid, system, opts.Kinds, limit)
	if err != nil {
		return behavior.UserSummary{}, err
	}
	if recent == nil {
		recent = []behavior.RecentSubject{}
	}

	events, err := b.engine.behavior.ListByUser(ctx, b.scope, uid, behavior.ListOptions{
		Kinds:         opts.Kinds,
		SubjectSystem: system,
		Limit:         behavior.MaxListLimit,
	})
	if err != nil {
		return behavior.UserSummary{}, err
	}

	kindCounts := make(map[behavior.Kind]int64)
	var lastAt *time.Time
	for _, ev := range events {
		kindCounts[ev.Kind]++
		if lastAt == nil || ev.OccurredAt.After(*lastAt) {
			t := ev.OccurredAt.UTC()
			lastAt = &t
		}
	}
	return behavior.UserSummary{
		Scope:          b.scope,
		UserID:         uid,
		TotalEvents:    int64(len(events)),
		KindCounts:     kindCounts,
		RecentSubjects: recent,
		LastOccurredAt: lastAt,
	}, nil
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

func (b *scopedBackend) RecordJourney(ctx context.Context, req client.JourneyEventRequest, userID string) (client.JourneyAccepted, error) {
	if b.engine.journey == nil {
		return client.JourneyAccepted{}, fmt.Errorf("%w: journey", ErrNotConfigured)
	}
	ev, err := b.engine.journey.Record(ctx, journey.EventInput{
		Scope:        b.scope,
		Kind:         req.Kind,
		UserID:       userID,
		VisitorToken: req.VisitorID,
		SignedIn:     userID != "",
		Path:         req.Path,
		ProductKey:   req.ProductKey,
		Attribution:  req.Attribution,
		Properties:   req.Properties,
	})
	if err != nil {
		return client.JourneyAccepted{}, err
	}
	return client.JourneyAccepted{ID: ev.ID, OccurredAt: ev.OccurredAt}, nil
}

func (b *scopedBackend) IdentifyJourney(ctx context.Context, visitorToken, userID string) error {
	if b.engine.journey == nil {
		return fmt.Errorf("%w: journey", ErrNotConfigured)
	}
	_, err := b.engine.journey.Identify(ctx, b.scope, userID, visitorToken)
	return err
}

func (b *scopedBackend) EvaluateJourneyFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	if b.engine.journeyFun == nil {
		return journey.EvaluatedFunnel{}, fmt.Errorf("%w: journey_funnels", ErrNotConfigured)
	}
	params.Scope = b.scope
	return b.engine.journeyFun.EvaluateFunnel(ctx, params)
}

func (b *scopedBackend) ListPolls(ctx context.Context, viewer polls.ViewerRef, params client.PollListParams) ([]polls.Question, error) {
	if b.engine.polls == nil {
		return nil, fmt.Errorf("%w: polls", ErrNotConfigured)
	}
	questions, err := b.engine.polls.ListQuestions(ctx, polls.ListQuestionsOptions{
		Scope:    b.scope,
		Language: params.Language,
		Subject:  params.Subject,
		Viewer:   viewer,
	})
	if err != nil {
		return nil, err
	}
	if questions == nil {
		questions = []polls.Question{}
	}
	return questions, nil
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
		in.VisitorToken = strings.TrimSpace(viewer.VisitorToken)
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

func (b *scopedBackend) UpsertCatalogItems(ctx context.Context, items []catalog.Item) error {
	if b.engine.catalog == nil {
		return fmt.Errorf("%w: catalog", ErrNotConfigured)
	}
	return b.engine.catalog.Upsert(ctx, b.scope, items...)
}

func (b *scopedBackend) DeleteCatalogItems(ctx context.Context, refs []catalog.DeleteRef) error {
	if b.engine.catalog == nil {
		return fmt.Errorf("%w: catalog", ErrNotConfigured)
	}
	return b.engine.catalog.Delete(ctx, b.scope, refs...)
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
	return res, nil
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
