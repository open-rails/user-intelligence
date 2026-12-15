package embedded

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/client"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/recommend"
)

const (
	defaultContextRecommendationsLimit = 10
	defaultContextRecentEventsLimit    = 20
	defaultContextDeliveriesLimit      = 20
	maxContextDeliveriesLimit          = 100
)

// OutreachDispatcher executes guardrail-enforced outreach dispatch and
// zero-PII delivery summary/suppression reads. *outbox.Outbox satisfies it directly.
type OutreachDispatcher interface {
	Dispatch(ctx context.Context, scope string, req outbox.DispatchRequest) (outbox.DispatchResult, error)
	ListDeliverySummaries(ctx context.Context, scope, userID string, limit int) ([]outbox.DeliverySummary, error)
	IsSuppressedLedger(ctx context.Context, scope, channel, classification string, sensitive bool, userID, address string) (bool, string, error)
}

// ProfileMerger atomically merges sourceUserID into targetUserID within scope.
type ProfileMerger interface {
	MergeProfiles(ctx context.Context, scope, sourceUserID, targetUserID string) (profiles.Profile, error)
}

// ProfileSegmentStore is an optional interface implemented by ProfileStore
// backends (including *profiles/postgres.Store) that support paginated cohort
// queries.
type ProfileSegmentStore interface {
	QuerySegments(ctx context.Context, scope string, q profiles.SegmentQuery) (profiles.SegmentPage, error)
}

// MergeProfilesTx atomically merges sourceUserID into targetUserID in scope
// inside a host-owned PostgreSQL transaction across profiles, behavior,
// suppressions, outbox, notifications, feedback, and polls.
func (e *Engine) MergeProfilesTx(ctx context.Context, tx pgx.Tx, scope, sourceUserID, targetUserID string) (profiles.Profile, error) {
	if e.pool == nil {
		return profiles.Profile{}, fmt.Errorf("%w: MergeProfilesTx requires a PostgreSQL-backed Engine", ErrNotConfigured)
	}
	if tx == nil {
		return profiles.Profile{}, fmt.Errorf("%w: transaction required", profiles.ErrInvalid)
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	srcUID, err := profiles.ValidateUserID(sourceUserID)
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("source_user_id: %w", err)
	}
	tgtUID, err := profiles.ValidateUserID(targetUserID)
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("target_user_id: %w", err)
	}
	if srcUID == tgtUID {
		return profiles.Profile{}, fmt.Errorf("%w: source_user_id and target_user_id must differ", profiles.ErrInvalid)
	}

	notifyStore, err := notifypg.New(e.pool, notifypg.Config{Schema: e.schema, Scope: scope})
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("embedded: init notify store for merge: %w", err)
	}
	fbStore, err := feedbackpg.New(e.pool, feedbackpg.Config{Schema: e.schema, Scope: scope})
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("embedded: init feedback store for merge: %w", err)
	}

	merged, alreadyMerged, err := e.pgProfiles.MergeTx(ctx, tx, scope, srcUID, tgtUID)
	if err != nil {
		return profiles.Profile{}, err
	}
	if alreadyMerged {
		return merged, nil
	}
	if err := e.pgBehavior.MergeUserTx(ctx, tx, scope, srcUID, tgtUID); err != nil {
		return profiles.Profile{}, err
	}
	if e.outbox != nil {
		if err := e.outbox.MergeUserTx(ctx, tx, scope, srcUID, tgtUID); err != nil {
			return profiles.Profile{}, err
		}
	}
	if err := notifyStore.MergeUserTx(ctx, tx, srcUID, tgtUID, merged.Consent.EmailMarketing); err != nil {
		return profiles.Profile{}, err
	}
	if err := fbStore.MergeCustomerTx(ctx, tx, srcUID, tgtUID); err != nil {
		return profiles.Profile{}, err
	}
	if err := e.pgPolls.MergeUserTx(ctx, tx, scope, srcUID, tgtUID); err != nil {
		return profiles.Profile{}, err
	}
	return merged, nil
}

func (b *scopedBackend) outreachDispatcher() OutreachDispatcher {
	if b.engine.outreach != nil {
		return b.engine.outreach
	}
	if b.engine.outbox != nil {
		return b.engine.outbox
	}
	return nil
}

func (b *scopedBackend) DispatchOutreach(ctx context.Context, req client.DispatchOutreachRequest) (client.DispatchOutreachResult, error) {
	dispatcher := b.outreachDispatcher()
	if dispatcher == nil {
		return client.DispatchOutreachResult{}, fmt.Errorf("%w: outreach", ErrNotConfigured)
	}
	outReq := convertDispatchRequest(req)
	res, err := dispatcher.Dispatch(ctx, b.scope, outReq)
	if err != nil {
		return client.DispatchOutreachResult{}, err
	}
	return client.DispatchOutreachResult{
		Decision:      res.Decision,
		Reason:        res.Reason,
		DeliveryID:    res.DeliveryID,
		ScheduledFor:  res.ScheduledFor,
		ExperimentKey: res.ExperimentKey,
	}, nil
}

func (b *scopedBackend) GetOutreachContext(ctx context.Context, userID string, opts client.OutreachContextOptions) (client.OutreachContext, error) {
	if b.engine.profiles == nil {
		return client.OutreachContext{}, fmt.Errorf("%w: profiles", ErrNotConfigured)
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return client.OutreachContext{}, err
	}

	recLimit := opts.RecommendationsLimit
	if recLimit == 0 {
		recLimit = defaultContextRecommendationsLimit
	}
	if recLimit < 1 || recLimit > recommend.MaxRecommendLimit {
		return client.OutreachContext{}, fmt.Errorf("%w: recommendations_limit must be 1-%d", recommend.ErrInvalid, recommend.MaxRecommendLimit)
	}
	eventsLimit := opts.RecentEventsLimit
	if eventsLimit == 0 {
		eventsLimit = defaultContextRecentEventsLimit
	}
	if eventsLimit < 1 || eventsLimit > behavior.MaxListLimit {
		return client.OutreachContext{}, fmt.Errorf("%w: recent_events_limit must be 1-%d", behavior.ErrInvalid, behavior.MaxListLimit)
	}
	deliveriesLimit := opts.RecentDeliveriesLimit
	if deliveriesLimit == 0 {
		deliveriesLimit = defaultContextDeliveriesLimit
	}
	if deliveriesLimit < 1 || deliveriesLimit > maxContextDeliveriesLimit {
		return client.OutreachContext{}, fmt.Errorf("%w: recent_deliveries_limit must be 1-%d", outbox.ErrInvalid, maxContextDeliveriesLimit)
	}
	channelFilter := strings.ToLower(strings.TrimSpace(opts.Channel))
	if channelFilter != "" && !outbox.ValidDispatchChannel(channelFilter) {
		return client.OutreachContext{}, fmt.Errorf("%w: channel must be inbox, email, sms, or discord_dm", outbox.ErrInvalid)
	}

	prof, err := b.engine.profiles.Get(ctx, b.scope, uid)
	if err != nil {
		return client.OutreachContext{}, err
	}

	dispatcher := b.outreachDispatcher()
	now := b.engine.now().UTC()

	channels := []string{outbox.ChannelInbox, outbox.ChannelEmail, outbox.ChannelSMS, outbox.ChannelDiscordDM}
	if channelFilter != "" {
		channels = []string{channelFilter}
	}
	eligibility := make(map[string]client.ChannelEligibility, len(channels))
	for _, ch := range channels {
		if prof.ErasedAt != nil {
			eligibility[ch] = client.ChannelEligibility{
				Eligible: false,
				Reason:   profiles.ReasonErased,
			}
			continue
		}
		var suppressed bool
		var supReason string
		if ch != outbox.ChannelInbox && dispatcher != nil {
			sup, reason, serr := dispatcher.IsSuppressedLedger(ctx, b.scope, ch, outbox.ClassificationOutreach, false, uid, "")
			if serr != nil {
				return client.OutreachContext{}, serr
			}
			suppressed = sup
			supReason = reason
		}
		var ok bool
		var consentReason string
		if ch == outbox.ChannelInbox {
			ok, consentReason = profiles.CanSendProactive(prof, "", now, 0, 0)
		} else {
			ok, consentReason = profiles.CanSendChannel(prof, ch, "", now, 0, 0)
		}
		switch {
		case suppressed:
			eligibility[ch] = client.ChannelEligibility{
				Eligible:   false,
				Suppressed: true,
				Reason:     supReason,
			}
		case !ok:
			eligibility[ch] = client.ChannelEligibility{
				Eligible: false,
				Reason:   consentReason,
			}
		default:
			eligibility[ch] = client.ChannelEligibility{
				Eligible: true,
			}
		}
	}

	behSummary := behavior.UserSummary{
		Scope:          b.scope,
		UserID:         uid,
		EventCounts:    map[behavior.Kind]int64{},
		RecentSubjects: []behavior.RecentSubject{},
	}
	recentEvents := []behavior.Event{}
	if b.engine.activityEvents != nil {
		links, lerr := b.listVisitorLinksForUser(ctx, uid)
		if lerr != nil {
			return client.OutreachContext{}, lerr
		}
		page, perr := b.engine.activityEvents.ListEvents(ctx, b.scope, behavior.ListEventsOptions{
			UserID: uid,
			Limit:  behavior.MaxListLimit,
		}, links)
		if perr != nil {
			return client.OutreachContext{}, perr
		}
		behSummary = summarizeUserEvents(b.scope, uid, page.Items, 20)
		if len(page.Items) > eventsLimit {
			recentEvents = page.Items[:eventsLimit]
		} else if len(page.Items) > 0 {
			recentEvents = page.Items
		}
	} else if b.engine.behavior != nil {
		recentSubj, serr := b.engine.behavior.RecentSubjects(ctx, b.scope, uid, "", nil, 20)
		if serr != nil {
			return client.OutreachContext{}, serr
		}
		if recentSubj == nil {
			recentSubj = []behavior.RecentSubject{}
		}
		allEvents, lerr := b.engine.behavior.ListByUser(ctx, b.scope, uid, behavior.ListOptions{
			Limit: behavior.MaxListLimit,
		})
		if lerr != nil {
			return client.OutreachContext{}, lerr
		}
		eventCounts := make(map[behavior.Kind]int64)
		var lastAt *time.Time
		for _, ev := range allEvents {
			eventCounts[ev.Event]++
			if lastAt == nil || ev.OccurredAt.After(*lastAt) {
				t := ev.OccurredAt.UTC()
				lastAt = &t
			}
		}
		behSummary = behavior.UserSummary{
			Scope:          b.scope,
			UserID:         uid,
			TotalEvents:    int64(len(allEvents)),
			EventCounts:    eventCounts,
			RecentSubjects: recentSubj,
			LastOccurredAt: lastAt,
		}
		if len(allEvents) > eventsLimit {
			recentEvents = allEvents[:eventsLimit]
		} else if len(allEvents) > 0 {
			recentEvents = allEvents
		}
	}

	recentDeliveries := []client.OutreachDeliverySummary{}
	if dispatcher != nil {
		summaries, derr := dispatcher.ListDeliverySummaries(ctx, b.scope, uid, deliveriesLimit)
		if derr != nil {
			return client.OutreachContext{}, derr
		}
		recentDeliveries = make([]client.OutreachDeliverySummary, len(summaries))
		for i, d := range summaries {
			recentDeliveries[i] = client.OutreachDeliverySummary{
				ID:             d.ID,
				Channel:        d.Channel,
				Category:       d.Category,
				Classification: d.Classification,
				Status:         d.Status,
				ExperimentKey:  d.ExperimentKey,
				SentAt:         d.SentAt,
				OpenedAt:       d.OpenedAt,
				OpenCount:      d.OpenCount,
				ClickedAt:      d.ClickedAt,
				ClickCount:     d.ClickCount,
				CreatedAt:      d.CreatedAt,
			}
		}
	}

	recommendations := []recommend.RankedItem{}
	if b.engine.recommend != nil {
		recRes, rerr := b.engine.recommend.Recommend(ctx, b.scope, recommend.RecommendQuery{
			UserID:      uid,
			ExcludeSeen: true,
			Limit:       recLimit,
		})
		if rerr != nil {
			return client.OutreachContext{}, rerr
		}
		if recRes.Items != nil {
			recommendations = recRes.Items
		}
	}

	return client.OutreachContext{
		Profile:          prof,
		Eligibility:      eligibility,
		BehaviorSummary:  behSummary,
		RecentEvents:     recentEvents,
		RecentDeliveries: recentDeliveries,
		Recommendations:  recommendations,
	}, nil
}

func (b *scopedBackend) ListDeliveries(ctx context.Context, opts client.ListDeliveriesOptions) (client.DeliveryPage, error) {
	if b.engine.outbox == nil {
		return client.DeliveryPage{}, fmt.Errorf("%w: outreach", ErrNotConfigured)
	}
	scoped, err := b.engine.outbox.ForScope(b.scope)
	if err != nil {
		return client.DeliveryPage{}, err
	}
	page, err := scoped.ListDeliveries(ctx, outbox.ListDeliveriesOptions{
		UserID:   opts.UserID,
		Channel:  opts.Channel,
		Category: opts.Category,
		Status:   opts.Status,
		Since:    opts.Since,
		Before:   opts.Before,
		Limit:    opts.Limit,
		Cursor:   opts.Cursor,
	})
	if err != nil {
		return client.DeliveryPage{}, err
	}
	items := make([]client.DeliveryRecord, len(page.Items))
	for i, r := range page.Items {
		rec := client.DeliveryRecord{
			ID:             r.ID,
			MessageID:      r.MessageID,
			UserID:         r.UserID,
			Channel:        r.Channel,
			Category:       r.Category,
			Classification: r.Classification,
			Sensitive:      r.Sensitive,
			Address:        r.Address,
			Title:          r.Title,
			Body:           r.Body,
			Locale:         r.Locale,
			Status:         r.Status,
			Attempts:       r.Attempts,
			Error:          r.Error,
			SentAt:         r.SentAt,
			OpenedAt:       r.OpenedAt,
			OpenCount:      r.OpenCount,
			ClickedAt:      r.ClickedAt,
			ClickCount:     r.ClickCount,
			CreatedAt:      r.CreatedAt,
		}
		if len(r.Fields) > 0 {
			fields := make([]client.OutreachField, len(r.Fields))
			for j, f := range r.Fields {
				fields[j] = client.OutreachField{
					Key:   f.Key,
					Label: f.Label,
					Value: f.Value,
					Type:  string(f.Type),
				}
			}
			rec.Fields = fields
		}
		if r.Link != nil {
			rec.Link = &client.OutreachLink{
				Label: r.Link.Label,
				URL:   r.Link.URL,
			}
		}
		items[i] = rec
	}
	return client.DeliveryPage{
		Items:      items,
		NextCursor: page.NextCursor,
		HasMore:    page.HasMore,
	}, nil
}

func (b *scopedBackend) ReleaseDeliveries(ctx context.Context, req client.ReleaseDeliveriesRequest) (int64, error) {
	if b.engine.outbox == nil {
		return 0, fmt.Errorf("%w: outreach", ErrNotConfigured)
	}
	hasFilters := strings.TrimSpace(req.Channel) != "" ||
		strings.TrimSpace(req.Category) != "" ||
		strings.TrimSpace(req.UserID) != "" ||
		!req.Since.IsZero() ||
		!req.Before.IsZero() ||
		req.Limit != 0
	if req.All && len(req.IDs) > 0 {
		return 0, fmt.Errorf("%w: ids and all cannot both be set", outbox.ErrInvalid)
	}
	if !req.All && len(req.IDs) == 0 {
		return 0, fmt.Errorf("%w: ids must be non-empty or all must be true", outbox.ErrInvalid)
	}
	if !req.All && hasFilters {
		return 0, fmt.Errorf("%w: filter fields require all=true", outbox.ErrInvalid)
	}
	if req.All {
		return b.engine.outbox.ReleaseAll(ctx, b.scope, outbox.ReleaseFilter{
			Channel:  req.Channel,
			Category: req.Category,
			UserID:   req.UserID,
			Since:    req.Since,
			Before:   req.Before,
			Limit:    req.Limit,
		})
	}
	return b.engine.outbox.Release(ctx, b.scope, req.IDs)
}

func (b *scopedBackend) DiscardDeliveries(ctx context.Context, req client.DiscardDeliveriesRequest) (int64, error) {
	if b.engine.outbox == nil {
		return 0, fmt.Errorf("%w: outreach", ErrNotConfigured)
	}
	return b.engine.outbox.Discard(ctx, b.scope, req.IDs, req.Reason)
}

func (b *scopedBackend) MergeProfiles(ctx context.Context, sourceUserID, targetUserID string) (profiles.Profile, error) {
	srcUID, err := profiles.ValidateUserID(sourceUserID)
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("source_user_id: %w", err)
	}
	tgtUID, err := profiles.ValidateUserID(targetUserID)
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("target_user_id: %w", err)
	}
	if srcUID == tgtUID {
		return profiles.Profile{}, fmt.Errorf("%w: source_user_id and target_user_id must differ", profiles.ErrInvalid)
	}
	if b.engine.pool != nil {
		var merged profiles.Profile
		err := pgx.BeginFunc(ctx, b.engine.pool, func(tx pgx.Tx) error {
			var merr error
			merged, merr = b.engine.MergeProfilesTx(ctx, tx, b.scope, srcUID, tgtUID)
			return merr
		})
		return merged, err
	}
	if b.engine.merger != nil {
		return b.engine.merger.MergeProfiles(ctx, b.scope, srcUID, tgtUID)
	}
	if m, ok := b.engine.profiles.(ProfileMerger); ok {
		return m.MergeProfiles(ctx, b.scope, srcUID, tgtUID)
	}
	return profiles.Profile{}, fmt.Errorf("%w: profiles_merge", ErrNotConfigured)
}

func (b *scopedBackend) QuerySegments(ctx context.Context, query profiles.SegmentQuery) (profiles.SegmentPage, error) {
	segStore, ok := b.engine.profiles.(ProfileSegmentStore)
	if !ok || segStore == nil {
		return profiles.SegmentPage{}, fmt.Errorf("%w: segments", ErrNotConfigured)
	}
	page, err := segStore.QuerySegments(ctx, b.scope, query)
	if err != nil {
		return profiles.SegmentPage{}, err
	}
	if page.Items == nil {
		page.Items = []profiles.Profile{}
	}
	return page, nil
}

func convertDispatchRequest(req client.DispatchOutreachRequest) outbox.DispatchRequest {
	out := outbox.DispatchRequest{
		ID:             req.ID,
		UserID:         req.UserID,
		Channel:        req.Channel,
		Category:       req.Category,
		Classification: req.Classification,
		Destination:    req.Destination,
		Title:          req.Title,
		Body:           req.Body,
		Locale:         req.Locale,
		Brand:          req.Brand,
		ToName:         req.ToName,
		Unsubscribe:    req.Unsubscribe,
		ExperimentKey:  req.ExperimentKey,
	}
	if len(req.Fields) > 0 {
		fields := make([]message.Field, len(req.Fields))
		for i, f := range req.Fields {
			fields[i] = message.Field{
				Key:   f.Key,
				Label: f.Label,
				Value: f.Value,
				Type:  message.FieldType(f.Type),
			}
		}
		out.Fields = fields
	}
	if req.Link != nil {
		out.Link = &message.Link{
			Label: req.Link.Label,
			URL:   req.Link.URL,
		}
	}
	if req.From != nil {
		out.From = &message.Address{
			Name:  req.From.Name,
			Email: req.From.Email,
		}
	}
	if req.ReplyTo != nil {
		out.ReplyTo = &message.Address{
			Name:  req.ReplyTo.Name,
			Email: req.ReplyTo.Email,
		}
	}
	if req.Guardrails != nil {
		gp := &outbox.GuardrailPolicy{
			Topic:             req.Guardrails.Topic,
			ProactiveCooldown: req.Guardrails.ProactiveCooldown,
			MaxProactive30d:   req.Guardrails.MaxProactive30d,
		}
		if req.Guardrails.QuietHours != nil {
			qh := outbox.QuietHours{
				StartHour:       req.Guardrails.QuietHours.StartHour,
				EndHour:         req.Guardrails.QuietHours.EndHour,
				Action:          req.Guardrails.QuietHours.Action,
				DefaultTimezone: req.Guardrails.QuietHours.DefaultTimezone,
			}
			gp.QuietHours = &qh
		}
		if len(req.Guardrails.ChannelCaps) > 0 {
			caps := make(map[string]outbox.FrequencyCap, len(req.Guardrails.ChannelCaps))
			for k, v := range req.Guardrails.ChannelCaps {
				caps[k] = outbox.FrequencyCap{MaxSends: v.MaxSends, Window: v.Window}
			}
			gp.ChannelCaps = caps
		}
		if req.Guardrails.GlobalCap != nil {
			gc := outbox.FrequencyCap{MaxSends: req.Guardrails.GlobalCap.MaxSends, Window: req.Guardrails.GlobalCap.Window}
			gp.GlobalCap = &gc
		}
		if req.Guardrails.AbortIfEvent != nil {
			ae := outbox.AbortIfEvent{
				Events:        append([]behavior.Kind(nil), req.Guardrails.AbortIfEvent.Events...),
				SubjectSystem: req.Guardrails.AbortIfEvent.SubjectSystem,
				SubjectType:   req.Guardrails.AbortIfEvent.SubjectType,
				SubjectID:     req.Guardrails.AbortIfEvent.SubjectID,
				Since:         req.Guardrails.AbortIfEvent.Since,
			}
			gp.AbortIfEvent = &ae
		}
		if req.Guardrails.Holdout != nil {
			h := outbox.HoldoutConfig{
				ExperimentKey: req.Guardrails.Holdout.ExperimentKey,
				Percent:       req.Guardrails.Holdout.Percent,
			}
			gp.Holdout = &h
		}
		out.Guardrails = gp
	}
	return out
}
