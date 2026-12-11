package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/feedback"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/notify"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	pollspg "github.com/open-rails/user-intelligence/polls/postgres"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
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

func (s *Server) registerOutreachRoutes(mux *http.ServeMux) {
	mux.Handle("POST /v1/outreach/dispatch", s.guard(s.handleDispatchOutreach, RoleService, RoleAdmin))
	mux.Handle("GET /v1/outreach/context/{user_id}", s.guard(s.handleGetOutreachContext, RoleService, RoleAdmin))
	mux.Handle("POST /v1/profiles/merge", s.guard(s.handleMergeProfiles, RoleService, RoleAdmin))
}

func (s *Server) outreachDispatcher() OutreachDispatcher {
	if s.outreach != nil {
		return s.outreach
	}
	if s.outbox != nil {
		return s.outbox
	}
	return nil
}

func (s *Server) handleDispatchOutreach(w http.ResponseWriter, r *http.Request, key compiledKey) {
	dispatcher := s.outreachDispatcher()
	if dispatcher == nil {
		s.handleNotConfigured("outreach")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req client.DispatchOutreachRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}

	outReq, err := convertDispatchRequest(req)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}

	res, err := dispatcher.Dispatch(r.Context(), key.scope, outReq)
	if err != nil {
		s.failOutreach(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, client.DispatchOutreachResult{
		Decision:      res.Decision,
		Reason:        res.Reason,
		DeliveryID:    res.DeliveryID,
		ScheduledFor:  res.ScheduledFor,
		ExperimentKey: res.ExperimentKey,
	})
}

func (s *Server) handleGetOutreachContext(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.profiles == nil {
		s.handleNotConfigured("profiles")(w, r, key)
		return
	}
	uid, err := profiles.ValidateUserID(r.PathValue("user_id"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}

	q := r.URL.Query()
	recLimit := defaultContextRecommendationsLimit
	if raw := strings.TrimSpace(q.Get("recommendations_limit")); raw != "" {
		n, perr := strconv.Atoi(raw)
		if perr != nil || n < 1 || n > recommend.MaxRecommendLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("recommendations_limit must be 1-%d", recommend.MaxRecommendLimit))
			return
		}
		recLimit = n
	}
	eventsLimit := defaultContextRecentEventsLimit
	if raw := strings.TrimSpace(q.Get("recent_events_limit")); raw != "" {
		n, perr := strconv.Atoi(raw)
		if perr != nil || n < 1 || n > behavior.MaxListLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("recent_events_limit must be 1-%d", behavior.MaxListLimit))
			return
		}
		eventsLimit = n
	}
	deliveriesLimit := defaultContextDeliveriesLimit
	if raw := strings.TrimSpace(q.Get("recent_deliveries_limit")); raw != "" {
		n, perr := strconv.Atoi(raw)
		if perr != nil || n < 1 || n > maxContextDeliveriesLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("recent_deliveries_limit must be 1-%d", maxContextDeliveriesLimit))
			return
		}
		deliveriesLimit = n
	}
	channelFilter := strings.ToLower(strings.TrimSpace(q.Get("channel")))
	if channelFilter != "" && !outbox.ValidDispatchChannel(channelFilter) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "channel must be inbox, email, sms, or discord_dm")
		return
	}

	ctx := r.Context()
	prof, err := s.profiles.Get(ctx, key.scope, uid)
	if err != nil {
		s.failProfiles(w, r, err)
		return
	}

	dispatcher := s.outreachDispatcher()
	now := s.now().UTC()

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
			sup, reason, serr := dispatcher.IsSuppressedLedger(ctx, key.scope, ch, outbox.ClassificationOutreach, false, uid, "")
			if serr != nil {
				s.failOutreach(w, r, serr)
				return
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
		Scope:          key.scope,
		UserID:         uid,
		EventCounts:    map[behavior.Kind]int64{},
		RecentSubjects: []behavior.RecentSubject{},
	}
	recentEvents := []behavior.Event{}
	if s.activityEvents != nil {
		links, lerr := s.listVisitorLinksForUser(ctx, key.scope, uid)
		if lerr != nil {
			s.failBehavior(w, r, lerr)
			return
		}
		page, perr := s.activityEvents.ListEvents(ctx, key.scope, behavior.ListEventsOptions{
			UserID: uid,
			Limit:  behavior.MaxListLimit,
		}, links)
		if perr != nil {
			s.failBehavior(w, r, perr)
			return
		}
		behSummary = summarizeUserEvents(key.scope, uid, page.Items, 20)
		if len(page.Items) > eventsLimit {
			recentEvents = page.Items[:eventsLimit]
		} else if len(page.Items) > 0 {
			recentEvents = page.Items
		}
	} else if s.behavior != nil {
		recentSubj, serr := s.behavior.RecentSubjects(ctx, key.scope, uid, "", nil, 20)
		if serr != nil {
			s.failBehavior(w, r, serr)
			return
		}
		if recentSubj == nil {
			recentSubj = []behavior.RecentSubject{}
		}
		allEvents, lerr := s.behavior.ListByUser(ctx, key.scope, uid, behavior.ListOptions{
			Limit: behavior.MaxListLimit,
		})
		if lerr != nil {
			s.failBehavior(w, r, lerr)
			return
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
			Scope:          key.scope,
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
		summaries, derr := dispatcher.ListDeliverySummaries(ctx, key.scope, uid, deliveriesLimit)
		if derr != nil {
			s.failOutreach(w, r, derr)
			return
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
	if s.intelligence != nil {
		recRes, rerr := s.intelligence.Recommend(ctx, key.scope, recommend.RecommendQuery{
			UserID:      uid,
			ExcludeSeen: true,
			Limit:       recLimit,
		})
		if rerr != nil {
			s.failRecommend(w, r, rerr)
			return
		}
		if recRes.Items != nil {
			recommendations = recRes.Items
		}
	}

	writeJSON(w, http.StatusOK, client.OutreachContext{
		Profile:          prof,
		Eligibility:      eligibility,
		BehaviorSummary:  behSummary,
		RecentEvents:     recentEvents,
		RecentDeliveries: recentDeliveries,
		Recommendations:  recommendations,
	})
}

func (s *Server) handleMergeProfiles(w http.ResponseWriter, r *http.Request, key compiledKey) {
	merger := s.profileMerger()
	if merger == nil {
		s.handleNotConfigured("profiles_merge")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req client.MergeProfilesRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	srcUID, err := profiles.ValidateUserID(req.SourceUserID)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "source_user_id: "+err.Error())
		return
	}
	tgtUID, err := profiles.ValidateUserID(req.TargetUserID)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "target_user_id: "+err.Error())
		return
	}
	if srcUID == tgtUID {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "source_user_id and target_user_id must differ")
		return
	}

	merged, err := merger.MergeProfiles(r.Context(), key.scope, srcUID, tgtUID)
	if err != nil {
		switch {
		case errors.Is(err, profiles.ErrErased), errors.Is(err, notify.ErrRecipientErased):
			replyError(w, http.StatusConflict, CodeConflict, err.Error())
		case errors.Is(err, profiles.ErrNotFound):
			replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
		case errors.Is(err, profiles.ErrInvalid),
			errors.Is(err, behavior.ErrInvalid),
			errors.Is(err, outbox.ErrInvalid),
			errors.Is(err, feedback.ErrInvalid),
			errors.Is(err, polls.ErrInvalid):
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		default:
			s.internal(w, r, "merge_profiles", err)
		}
		return
	}
	writeJSON(w, http.StatusOK, merged)
}

func (s *Server) profileMerger() ProfileMerger {
	if s.merger != nil {
		return s.merger
	}
	if s.pgMerger != nil {
		return s.pgMerger
	}
	if m, ok := s.profiles.(ProfileMerger); ok {
		return m
	}
	return nil
}

func (s *Server) failOutreach(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, outbox.ErrInvalid),
		errors.Is(err, profiles.ErrInvalid),
		errors.Is(err, message.ErrNoAddress),
		errors.Is(err, outbox.ErrInvalidPhone),
		errors.Is(err, outbox.ErrSMSTooLong),
		errors.Is(err, outbox.ErrInvalidDiscordUserID),
		errors.Is(err, outbox.ErrDiscordDMTooLong):
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	case errors.Is(err, profiles.ErrErased):
		replyError(w, http.StatusConflict, CodeConflict, err.Error())
	case errors.Is(err, profiles.ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	default:
		s.internal(w, r, "outreach", err)
	}
}

func convertDispatchRequest(req client.DispatchOutreachRequest) (outbox.DispatchRequest, error) {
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
	return out, nil
}

type pgAtomicMerger struct {
	pool     *pgxpool.Pool
	schema   string
	profiles *profilespg.Store
	behavior *behaviorpg.Store
	polls    *pollspg.Store
	outbox   *outbox.Outbox
}

func (m *pgAtomicMerger) MergeProfiles(ctx context.Context, scope, sourceUserID, targetUserID string) (profiles.Profile, error) {
	notifyStore, err := notifypg.New(m.pool, notifypg.Config{Schema: m.schema, Scope: scope})
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("server: init notify store for merge: %w", err)
	}
	fbStore, err := feedbackpg.New(m.pool, feedbackpg.Config{Schema: m.schema, Scope: scope})
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("server: init feedback store for merge: %w", err)
	}

	var merged profiles.Profile
	err = pgx.BeginFunc(ctx, m.pool, func(tx pgx.Tx) error {
		p, alreadyMerged, merr := m.profiles.MergeTx(ctx, tx, scope, sourceUserID, targetUserID)
		if merr != nil {
			return merr
		}
		merged = p
		if alreadyMerged {
			return nil
		}
		if err := m.behavior.MergeUserTx(ctx, tx, scope, sourceUserID, targetUserID); err != nil {
			return err
		}
		if m.outbox != nil {
			if err := m.outbox.MergeUserTx(ctx, tx, scope, sourceUserID, targetUserID); err != nil {
				return err
			}
		}
		if err := notifyStore.MergeUserTx(ctx, tx, sourceUserID, targetUserID, p.Consent.EmailMarketing); err != nil {
			return err
		}
		if err := fbStore.MergeCustomerTx(ctx, tx, sourceUserID, targetUserID); err != nil {
			return err
		}
		if err := m.polls.MergeUserTx(ctx, tx, scope, sourceUserID, targetUserID); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return profiles.Profile{}, err
	}
	return merged, nil
}
