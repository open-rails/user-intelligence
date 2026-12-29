package embedded

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/client"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/recommend"
	"golang.org/x/sync/errgroup"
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

// CommunicationLogStore is an optional interface implemented by *outbox.Outbox
// (and custom OutreachDispatcher backends) supporting category deduplication
// batch checks, inbound reply recording, per-user communication history, and
// bidirectional thread retrieval.
type CommunicationLogStore interface {
	CheckNotifiedCategory(ctx context.Context, scope, category string, userIDs []string) (map[string]outbox.CategoryReceipt, error)
	RecordInboundMessage(ctx context.Context, scope string, req outbox.InboundMessageRequest) (outbox.RecordInboundMessageResult, error)
	ListUserHistory(ctx context.Context, opts outbox.ListUserHistoryOptions) (outbox.UserHistoryPage, error)
	GetThread(ctx context.Context, opts outbox.GetThreadOptions) (outbox.Thread, error)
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

func (b *scopedBackend) communicationLogStore() CommunicationLogStore {
	if b.engine.outreach != nil {
		if st, ok := b.engine.outreach.(CommunicationLogStore); ok {
			return st
		}
		return nil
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
		ThreadID:      res.ThreadID,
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

	dispatcher := b.outreachDispatcher()
	now := b.engine.now().UTC()

	channels := []string{outbox.ChannelInbox, outbox.ChannelEmail, outbox.ChannelSMS, outbox.ChannelDiscordDM}
	if channelFilter != "" {
		channels = []string{channelFilter}
	}
	nonInboxChannels := make([]string, 0, len(channels))
	for _, ch := range channels {
		if ch != outbox.ChannelInbox {
			nonInboxChannels = append(nonInboxChannels, ch)
		}
	}

	var (
		prof    profiles.Profile
		profErr error

		supMu               sync.Mutex
		suppressedByChannel = make(map[string]string, len(nonInboxChannels))

		behSummary = behavior.UserSummary{
			Scope:          b.scope,
			UserID:         uid,
			EventCounts:    map[behavior.Kind]int64{},
			RecentSubjects: []behavior.RecentSubject{},
		}
		recentEvents     = []behavior.Event{}
		recentDeliveries = []client.OutreachDeliverySummary{}
		recommendations  = []recommend.RankedItem{}
	)

	g, gctx := errgroup.WithContext(ctx)

	// 1. Profile read.
	g.Go(func() error {
		p, perr := b.engine.profiles.Get(gctx, b.scope, uid)
		if perr != nil {
			profErr = perr
			return perr
		}
		prof = p
		return nil
	})

	// 2. Suppression check across all non-inbox channels (1 SQL query on readPool
	// for Postgres outbox, or parallel IsSuppressedLedger for custom dispatchers).
	if dispatcher != nil && len(nonInboxChannels) > 0 {
		if b.engine.readPool != nil && b.engine.outbox != nil && b.engine.outreach == nil {
			g.Go(func() error {
				supTbl := pgx.Identifier{b.engine.schema, "suppressions"}.Sanitize()
				rows, qerr := b.engine.readPool.Query(gctx,
					`SELECT channel, reason
FROM `+supTbl+`
WHERE scope=$1 AND channel = ANY($2::text[]) AND lifted_at IS NULL AND user_id=$3
ORDER BY channel ASC,
  CASE reason
    WHEN 'spam_complaint' THEN 1
    WHEN 'hard_bounce' THEN 2
    WHEN 'discord_dm_closed' THEN 3
    WHEN 'sms_stop' THEN 4
    WHEN 'unsubscribe' THEN 5
    ELSE 6
  END,
  created_at DESC`,
					b.scope, nonInboxChannels, uid,
				)
				if qerr != nil {
					return fmt.Errorf("embedded: batch check suppressions: %w", qerr)
				}
				defer rows.Close()
				for rows.Next() {
					var ch, reason string
					if serr := rows.Scan(&ch, &reason); serr != nil {
						return fmt.Errorf("embedded: scan suppression: %w", serr)
					}
					if _, already := suppressedByChannel[ch]; already {
						continue
					}
					if outbox.SuppressionBlocks(outbox.ClassificationOutreach, false, reason) {
						suppressedByChannel[ch] = reason
					}
				}
				return rows.Err()
			})
		} else {
			for _, ch := range nonInboxChannels {
				ch := ch
				g.Go(func() error {
					sup, reason, serr := dispatcher.IsSuppressedLedger(gctx, b.scope, ch, outbox.ClassificationOutreach, false, uid, "")
					if serr != nil {
						return serr
					}
					if sup {
						supMu.Lock()
						suppressedByChannel[ch] = reason
						supMu.Unlock()
					}
					return nil
				})
			}
		}
	}

	// 3. Recent behavior events + derived summary/recent_subjects (1 query, no separate RecentSubjects RT).
	if b.engine.activityEvents != nil {
		g.Go(func() error {
			links, lerr := b.listVisitorLinksForUser(gctx, uid)
			if lerr != nil {
				return lerr
			}
			page, perr := b.engine.activityEvents.ListEvents(gctx, b.scope, behavior.ListEventsOptions{
				UserID: uid,
				Limit:  behavior.MaxListLimit,
			}, links)
			if perr != nil {
				return perr
			}
			behSummary = summarizeUserEvents(b.scope, uid, page.Items, 20)
			if len(page.Items) > eventsLimit {
				recentEvents = page.Items[:eventsLimit]
			} else if len(page.Items) > 0 {
				recentEvents = page.Items
			}
			return nil
		})
	} else if b.engine.behavior != nil {
		g.Go(func() error {
			allEvents, lerr := b.engine.behavior.ListByUser(gctx, b.scope, uid, behavior.ListOptions{
				Limit: behavior.MaxListLimit,
			})
			if lerr != nil {
				return lerr
			}
			behSummary = summarizeUserEvents(b.scope, uid, allEvents, 20)
			if len(allEvents) > eventsLimit {
				recentEvents = allEvents[:eventsLimit]
			} else if len(allEvents) > 0 {
				recentEvents = allEvents
			}
			return nil
		})
	}

	// 4. Recent zero-PII delivery summaries.
	if dispatcher != nil {
		g.Go(func() error {
			summaries, derr := dispatcher.ListDeliverySummaries(gctx, b.scope, uid, deliveriesLimit)
			if derr != nil {
				return derr
			}
			out := make([]client.OutreachDeliverySummary, len(summaries))
			for i, d := range summaries {
				out[i] = client.OutreachDeliverySummary{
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
			recentDeliveries = out
			return nil
		})
	}

	// 5. Personalized recommendations.
	if b.engine.recommend != nil {
		g.Go(func() error {
			recRes, rerr := b.engine.recommend.Recommend(gctx, b.scope, recommend.RecommendQuery{
				UserID:      uid,
				ExcludeSeen: true,
				Limit:       recLimit,
			})
			if rerr != nil {
				return rerr
			}
			if recRes.Items != nil {
				recommendations = recRes.Items
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		if profErr != nil {
			return client.OutreachContext{}, profErr
		}
		return client.OutreachContext{}, err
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
		supReason, suppressed := suppressedByChannel[ch]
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
			ThreadID:       r.ThreadID,
			InReplyTo:      r.InReplyTo,
			AuthorKind:     r.AuthorKind,
			AuthorID:       r.AuthorID,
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

func (b *scopedBackend) CheckNotifiedCategory(ctx context.Context, category string, userIDs []string) (map[string]client.CategoryReceipt, error) {
	store := b.communicationLogStore()
	if store == nil {
		return nil, fmt.Errorf("%w: outbox", ErrNotConfigured)
	}
	raw, err := store.CheckNotifiedCategory(ctx, b.scope, category, userIDs)
	if err != nil {
		return nil, err
	}
	out := make(map[string]client.CategoryReceipt, len(raw))
	for uid, rec := range raw {
		out[uid] = client.CategoryReceipt{
			DeliveryID: rec.DeliveryID,
			ThreadID:   rec.ThreadID,
			Channel:    rec.Channel,
			Status:     rec.Status,
			SentAt:     rec.SentAt,
			CreatedAt:  rec.CreatedAt,
		}
	}
	return out, nil
}

func (b *scopedBackend) RecordInboundMessage(ctx context.Context, req client.InboundMessageRequest) (client.RecordInboundMessageResult, error) {
	store := b.communicationLogStore()
	if store == nil {
		return client.RecordInboundMessageResult{}, fmt.Errorf("%w: outbox", ErrNotConfigured)
	}
	res, err := store.RecordInboundMessage(ctx, b.scope, outbox.InboundMessageRequest{
		ExternalID:   req.ExternalID,
		ThreadID:     req.ThreadID,
		UserID:       req.UserID,
		Category:     req.Category,
		FromAddress:  req.FromAddress,
		ToAddress:    req.ToAddress,
		Subject:      req.Subject,
		BodyText:     req.BodyText,
		BodyHTML:     req.BodyHTML,
		RFCMessageID: req.RFCMessageID,
		InReplyTo:    req.InReplyTo,
		References:   req.References,
		ReceivedAt:   req.ReceivedAt,
	})
	if err != nil {
		return client.RecordInboundMessageResult{}, err
	}
	return client.RecordInboundMessageResult{
		Created: res.Created,
		Message: client.InboundMessage{
			ID:            res.Message.ID,
			ThreadID:      res.Message.ThreadID,
			UserID:        res.Message.UserID,
			Category:      res.Message.Category,
			MatchedBy:     res.Message.MatchedBy,
			MatchConflict: res.Message.MatchConflict,
			FromAddress:   res.Message.FromAddress,
			ToAddress:     res.Message.ToAddress,
			Subject:       res.Message.Subject,
			BodyText:      res.Message.BodyText,
			BodyHTML:      res.Message.BodyHTML,
			RFCMessageID:  res.Message.RFCMessageID,
			InReplyTo:     res.Message.InReplyTo,
			References:    res.Message.References,
			ExternalID:    res.Message.ExternalID,
			ReceivedAt:    res.Message.ReceivedAt,
			CreatedAt:     res.Message.CreatedAt,
		},
	}, nil
}

func convertCommunicationMessage(m outbox.CommunicationMessage) client.CommunicationMessage {
	out := client.CommunicationMessage{
		ID:             m.ID,
		Direction:      m.Direction,
		ThreadID:       m.ThreadID,
		UserID:         m.UserID,
		Channel:        m.Channel,
		Category:       m.Category,
		Classification: m.Classification,
		Sensitive:      m.Sensitive,
		AuthorKind:     m.AuthorKind,
		AuthorID:       m.AuthorID,
		Status:         m.Status,
		Subject:        m.Subject,
		BodyText:       m.BodyText,
		BodyHTML:       m.BodyHTML,
		FromAddress:    m.FromAddress,
		ToAddress:      m.ToAddress,
		RFCMessageID:   m.RFCMessageID,
		InReplyTo:      m.InReplyTo,
		MatchedBy:      m.MatchedBy,
		MatchConflict:  m.MatchConflict,
		SentAt:         m.SentAt,
		ReceivedAt:     m.ReceivedAt,
		OpenedAt:       m.OpenedAt,
		ClickedAt:      m.ClickedAt,
		CreatedAt:      m.CreatedAt,
	}
	if len(m.Fields) > 0 {
		fields := make([]client.OutreachField, len(m.Fields))
		for i, f := range m.Fields {
			fields[i] = client.OutreachField{
				Key:   f.Key,
				Label: f.Label,
				Value: f.Value,
				Type:  string(f.Type),
			}
		}
		out.Fields = fields
	}
	if m.Link != nil {
		out.Link = &client.OutreachLink{
			Label: m.Link.Label,
			URL:   m.Link.URL,
		}
	}
	return out
}

func (b *scopedBackend) ListUserHistory(ctx context.Context, userID string, opts client.ListUserHistoryOptions) (client.UserHistoryPage, error) {
	store := b.communicationLogStore()
	if store == nil {
		return client.UserHistoryPage{Items: []client.CommunicationMessage{}}, fmt.Errorf("%w: outbox", ErrNotConfigured)
	}
	page, err := store.ListUserHistory(ctx, outbox.ListUserHistoryOptions{
		Scope:     b.scope,
		UserID:    userID,
		ThreadID:  opts.ThreadID,
		Category:  opts.Category,
		Channel:   opts.Channel,
		Direction: opts.Direction,
		Since:     opts.Since,
		Before:    opts.Before,
		Limit:     opts.Limit,
		Cursor:    opts.Cursor,
		Order:     opts.Order,
	})
	if err != nil {
		return client.UserHistoryPage{Items: []client.CommunicationMessage{}}, err
	}
	items := make([]client.CommunicationMessage, len(page.Items))
	for i, m := range page.Items {
		items[i] = convertCommunicationMessage(m)
	}
	return client.UserHistoryPage{
		Items:      items,
		NextCursor: page.NextCursor,
		HasMore:    page.HasMore,
	}, nil
}

func (b *scopedBackend) GetThread(ctx context.Context, threadID string, opts client.GetThreadOptions) (client.Thread, error) {
	store := b.communicationLogStore()
	if store == nil {
		return client.Thread{Messages: []client.CommunicationMessage{}}, fmt.Errorf("%w: outbox", ErrNotConfigured)
	}
	th, err := store.GetThread(ctx, outbox.GetThreadOptions{Scope: b.scope, ThreadID: threadID, Limit: opts.Limit, Cursor: opts.Cursor, Order: opts.Order})
	if err != nil {
		return client.Thread{Messages: []client.CommunicationMessage{}}, err
	}
	msgs := make([]client.CommunicationMessage, len(th.Messages))
	for i, m := range th.Messages {
		msgs[i] = convertCommunicationMessage(m)
	}
	return client.Thread{
		ThreadID:   th.ThreadID,
		UserID:     th.UserID,
		Category:   th.Category,
		Messages:   msgs,
		NextCursor: th.NextCursor,
		HasMore:    th.HasMore,
	}, nil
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
	if b.engine.pool != nil && b.engine.pgProfiles != nil && b.engine.pgBehavior != nil && b.engine.pgPolls != nil {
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
		ID:              req.ID,
		UserID:          req.UserID,
		Channel:         req.Channel,
		Category:        req.Category,
		Classification:  req.Classification,
		Destination:     req.Destination,
		Title:           req.Title,
		Body:            req.Body,
		Locale:          req.Locale,
		Brand:           req.Brand,
		ToName:          req.ToName,
		Unsubscribe:     req.Unsubscribe,
		ExperimentKey:   req.ExperimentKey,
		OncePerCategory: req.OncePerCategory,
		ThreadID:        req.ThreadID,
		InReplyTo:       req.InReplyTo,
		AuthorKind:      req.AuthorKind,
		AuthorID:        req.AuthorID,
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
