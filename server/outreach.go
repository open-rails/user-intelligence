package server

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/internal/httpx"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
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
type OutreachDispatcher = embedded.OutreachDispatcher

// ProfileMerger atomically merges sourceUserID into targetUserID within scope.
type ProfileMerger = embedded.ProfileMerger

func (s *Server) registerOutreachRoutes(mux *http.ServeMux) {
	mux.Handle("POST /v1/outreach/dispatch", s.guard(s.handleDispatchOutreach, RoleService, RoleAdmin))
	mux.Handle("GET /v1/outreach/context/{user_id}", s.guard(s.handleGetOutreachContext, RoleService, RoleAdmin))
	mux.Handle("POST /v1/profiles/merge", s.guard(s.handleMergeProfiles, RoleService, RoleAdmin))

	// Per-user communication log, category deduplication checks, inbound replies, and email threads.
	mux.Handle("POST /v1/outbox/categories/check", s.guard(s.handleCheckNotifiedCategory, RoleService, RoleAdmin))
	mux.Handle("POST /v1/outbox/inbound", s.guard(s.handleRecordInboundMessage, RoleService, RoleAdmin))
	mux.Handle("GET /v1/outbox/users/{user_id}/history", s.guard(s.handleListUserHistory, RoleService, RoleAdmin))
	mux.Handle("GET /v1/outbox/threads/{thread_id}", s.guard(s.handleGetThread, RoleService, RoleAdmin))
}

func (s *Server) handleDispatchOutreach(w http.ResponseWriter, r *http.Request, key compiledKey) {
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
	res, err := s.engine.Scope(key.scope).DispatchOutreach(r.Context(), req)
	if err != nil {
		s.failOutreach(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetOutreachContext(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Profiles() == nil {
		s.handleNotConfigured("profiles")(w, r, key)
		return
	}
	uid, err := profiles.ValidateUserID(r.PathValue("user_id"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}

	q := r.URL.Query()
	opts := client.OutreachContextOptions{
		RecommendationsLimit:  defaultContextRecommendationsLimit,
		RecentEventsLimit:     defaultContextRecentEventsLimit,
		RecentDeliveriesLimit: defaultContextDeliveriesLimit,
	}
	if raw := strings.TrimSpace(q.Get("recommendations_limit")); raw != "" {
		n, perr := strconv.Atoi(raw)
		if perr != nil || n < 1 || n > recommend.MaxRecommendLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("recommendations_limit must be 1-%d", recommend.MaxRecommendLimit))
			return
		}
		opts.RecommendationsLimit = n
	}
	if raw := strings.TrimSpace(q.Get("recent_events_limit")); raw != "" {
		n, perr := strconv.Atoi(raw)
		if perr != nil || n < 1 || n > behavior.MaxListLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("recent_events_limit must be 1-%d", behavior.MaxListLimit))
			return
		}
		opts.RecentEventsLimit = n
	}
	if raw := strings.TrimSpace(q.Get("recent_deliveries_limit")); raw != "" {
		n, perr := strconv.Atoi(raw)
		if perr != nil || n < 1 || n > maxContextDeliveriesLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("recent_deliveries_limit must be 1-%d", maxContextDeliveriesLimit))
			return
		}
		opts.RecentDeliveriesLimit = n
	}
	channelFilter := strings.ToLower(strings.TrimSpace(q.Get("channel")))
	if channelFilter != "" && !outbox.ValidDispatchChannel(channelFilter) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "channel must be inbox, email, sms, or discord_dm")
		return
	}
	opts.Channel = channelFilter

	out, err := s.engine.Scope(key.scope).GetOutreachContext(r.Context(), uid, opts)
	if err != nil {
		s.failOutreach(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleMergeProfiles(w http.ResponseWriter, r *http.Request, key compiledKey) {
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

	merged, err := s.engine.Scope(key.scope).MergeProfiles(r.Context(), srcUID, tgtUID)
	if err != nil {
		switch {
		case errors.Is(err, embedded.ErrNotConfigured):
			s.handleNotConfigured("profiles_merge")(w, r, key)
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

func (s *Server) handleCheckNotifiedCategory(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req client.CheckNotifiedCategoryRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	notified, err := s.engine.Scope(key.scope).CheckNotifiedCategory(r.Context(), req.Category, req.UserIDs)
	if err != nil {
		s.failOutreach(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, client.CheckNotifiedCategoryResponse{
		Category: strings.TrimSpace(req.Category),
		Notified: notified,
	})
}

func (s *Server) handleRecordInboundMessage(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req client.InboundMessageRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	res, err := s.engine.Scope(key.scope).RecordInboundMessage(r.Context(), req)
	if err != nil {
		s.failOutreach(w, r, err)
		return
	}
	status := http.StatusOK
	if res.Created {
		status = http.StatusCreated
	}
	writeJSON(w, status, res)
}

func (s *Server) handleListUserHistory(w http.ResponseWriter, r *http.Request, key compiledKey) {
	userID := strings.TrimSpace(r.PathValue("user_id"))
	if userID == "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "user_id is required")
		return
	}
	q := r.URL.Query()
	opts := client.ListUserHistoryOptions{
		ThreadID:  strings.TrimSpace(q.Get("thread_id")),
		Category:  strings.TrimSpace(q.Get("category")),
		Channel:   strings.TrimSpace(q.Get("channel")),
		Direction: strings.TrimSpace(q.Get("direction")),
		Cursor:    strings.TrimSpace(q.Get("cursor")),
		Order:     strings.TrimSpace(q.Get("order")),
	}
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "since must be an RFC3339 timestamp")
			return
		}
		opts.Since = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("before")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "before must be an RFC3339 timestamp")
			return
		}
		opts.Before = t.UTC()
	}
	limit, err := httpx.ParseOptionalBoundedInt("limit", q.Get("limit"), 1, 100)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	opts.Limit = limit

	page, err := s.engine.Scope(key.scope).ListUserHistory(r.Context(), userID, opts)
	if err != nil {
		s.failOutreach(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGetThread(w http.ResponseWriter, r *http.Request, key compiledKey) {
	threadID := strings.TrimSpace(r.PathValue("thread_id"))
	if threadID == "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "thread_id is required")
		return
	}
	q := r.URL.Query()
	limit, err := httpx.ParseOptionalBoundedInt("limit", q.Get("limit"), 1, 100)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	th, err := s.engine.Scope(key.scope).GetThread(r.Context(), threadID, client.GetThreadOptions{
		Limit: limit, Cursor: q.Get("cursor"), Order: q.Get("order"),
	})
	if err != nil {
		s.failOutreach(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, th)
}

func (s *Server) failOutreach(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, embedded.ErrNotConfigured):
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "outreach subsystem is not configured")
	case errors.Is(err, outbox.ErrInvalid),
		errors.Is(err, outbox.ErrInvalidToken),
		errors.Is(err, profiles.ErrInvalid),
		errors.Is(err, behavior.ErrInvalid),
		errors.Is(err, recommend.ErrInvalid),
		errors.Is(err, message.ErrNoAddress),
		errors.Is(err, outbox.ErrInvalidPhone),
		errors.Is(err, outbox.ErrSMSTooLong),
		errors.Is(err, outbox.ErrInvalidDiscordUserID),
		errors.Is(err, outbox.ErrDiscordDMTooLong):
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	case errors.Is(err, profiles.ErrErased):
		replyError(w, http.StatusConflict, CodeConflict, err.Error())
	case errors.Is(err, outbox.ErrThreadNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, "thread not found")
	case errors.Is(err, profiles.ErrNotFound), errors.Is(err, outbox.ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	default:
		s.internal(w, r, "outreach", err)
	}
}
