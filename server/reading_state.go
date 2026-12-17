package server

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/embedded"
)

// ReadingStateWebhookConfig configures signed outbound webhook delivery of
// reading_state.updated and reading_state.deleted events for one scope.
type ReadingStateWebhookConfig = embedded.ReadingStateWebhookConfig

func (s *Server) registerReadingStateRoutes(mux *http.ServeMux) {
	mux.Handle("GET /v1/reading-state", s.guard(s.handleListReadingState, RoleService, RoleAdmin))
	mux.Handle("DELETE /v1/reading-state/{content_id}", s.guard(s.handleDeleteReadingState, RoleService, RoleAdmin))
	mux.Handle("DELETE /v1/reading-state", s.guard(s.handleClearReadingState, RoleService, RoleAdmin))
	mux.Handle("GET /v1/reading-state/changes", s.guard(s.handleListReadingStateChanges, RoleService, RoleAdmin))
}

func (s *Server) resolveReadingStateUserID(w http.ResponseWriter, r *http.Request) (string, bool) {
	hdrRaw := strings.TrimSpace(r.Header.Get(HeaderUserID))
	qryRaw := strings.TrimSpace(r.URL.Query().Get("user_id"))
	if hdrRaw == "" && qryRaw == "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, HeaderUserID+" header or user_id query parameter is required")
		return "", false
	}
	var hdrUID, qryUID string
	if hdrRaw != "" {
		u, err := behavior.ValidateUserID(hdrRaw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return "", false
		}
		hdrUID = u
	}
	if qryRaw != "" {
		u, err := behavior.ValidateUserID(qryRaw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return "", false
		}
		qryUID = u
	}
	if hdrUID != "" && qryUID != "" && hdrUID != qryUID {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "conflicting user_id between "+HeaderUserID+" header and user_id query parameter")
		return "", false
	}
	if hdrUID != "" {
		return hdrUID, true
	}
	return qryUID, true
}

func (s *Server) failReadingState(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, embedded.ErrNotConfigured) {
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "reading_state subsystem is not configured")
		return
	}
	if errors.Is(err, activity.ErrInvalid) || errors.Is(err, behavior.ErrInvalid) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	s.internal(w, r, "reading_state", err)
}

func (s *Server) handleListReadingState(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.ReadingStateStore() == nil {
		s.handleNotConfigured("reading_state")(w, r, key)
		return
	}
	userID, ok := s.resolveReadingStateUserID(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	var opts activity.ListReadingStateOptions
	opts.ContentKind = strings.TrimSpace(q.Get("content_kind"))
	opts.Cursor = strings.TrimSpace(q.Get("cursor"))

	for _, raw := range q["content_id"] {
		for _, part := range strings.Split(raw, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				opts.ContentIDs = append(opts.ContentIDs, trimmed)
			}
		}
	}
	if raw := strings.TrimSpace(q.Get("hidden")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "hidden must be a boolean")
			return
		}
		opts.Hidden = &b
	}
	if raw := strings.TrimSpace(q.Get("min_outcome")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < int(activity.OutcomeNone) || n > int(activity.OutcomeComplete) {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("min_outcome must be %d-%d", activity.OutcomeNone, activity.OutcomeComplete))
			return
		}
		mo := int16(n)
		opts.MinOutcome = &mo
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > activity.MaxReadingStateListLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("limit must be 1-%d", activity.MaxReadingStateListLimit))
			return
		}
		opts.Limit = n
	}

	page, err := s.engine.Scope(key.scope).ListReadingState(r.Context(), userID, opts)
	if err != nil {
		s.failReadingState(w, r, err)
		return
	}
	if page.Items == nil {
		page.Items = []activity.ReadingState{}
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleDeleteReadingState(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.ReadingStateStore() == nil {
		s.handleNotConfigured("reading_state")(w, r, key)
		return
	}
	userID, ok := s.resolveReadingStateUserID(w, r)
	if !ok {
		return
	}
	contentID, err := activity.ValidateContentID(r.PathValue("content_id"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	if err := s.engine.Scope(key.scope).DeleteReadingState(r.Context(), userID, contentID); err != nil {
		s.failReadingState(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleClearReadingState(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.ReadingStateStore() == nil {
		s.handleNotConfigured("reading_state")(w, r, key)
		return
	}
	userID, ok := s.resolveReadingStateUserID(w, r)
	if !ok {
		return
	}
	contentKind, err := activity.ValidateOptionalContentKind(r.URL.Query().Get("content_kind"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	deleted, err := s.engine.Scope(key.scope).ClearReadingState(r.Context(), userID, contentKind)
	if err != nil {
		s.failReadingState(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted})
}

func (s *Server) handleListReadingStateChanges(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.ReadingStateStore() == nil {
		s.handleNotConfigured("reading_state")(w, r, key)
		return
	}
	q := r.URL.Query()
	var opts activity.ListReadingStateChangesOptions
	opts.Cursor = strings.TrimSpace(q.Get("cursor"))
	opts.UserID = strings.TrimSpace(q.Get("user_id"))

	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			t, err = time.Parse(time.RFC3339, raw)
			if err != nil {
				replyError(w, http.StatusBadRequest, CodeInvalidRequest, "since must be an RFC3339 timestamp")
				return
			}
		}
		opts.Since = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > activity.MaxReadingStateChangesLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("limit must be 1-%d", activity.MaxReadingStateChangesLimit))
			return
		}
		opts.Limit = n
	}

	page, err := s.engine.Scope(key.scope).ListReadingStateChanges(r.Context(), opts)
	if err != nil {
		s.failReadingState(w, r, err)
		return
	}
	if page.Changes == nil {
		page.Changes = []activity.ReadingState{}
	}
	writeJSON(w, http.StatusOK, page)
}
