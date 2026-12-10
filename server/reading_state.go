package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/webhook"
)

// ReadingStateWebhookConfig configures signed outbound webhook delivery of
// reading_state.updated and reading_state.deleted events for one scope.
type ReadingStateWebhookConfig struct {
	Scope    string           `json:"scope"`
	Endpoint webhook.Endpoint `json:"endpoint"`
}

const maxConcurrentReadingStateWebhooks = 16

type readingStateWebhookEmitter struct {
	dispatcher *webhook.Dispatcher
	endpoints  map[string]webhook.Endpoint
	log        *slog.Logger
	now        func() time.Time
	sem        chan struct{}
	wg         sync.WaitGroup
}

func newReadingStateWebhookEmitter(cfgs []ReadingStateWebhookConfig, dispatcher *webhook.Dispatcher, log *slog.Logger, now func() time.Time) (*readingStateWebhookEmitter, error) {
	if len(cfgs) == 0 {
		return nil, nil
	}
	eps := make(map[string]webhook.Endpoint, len(cfgs))
	for i, c := range cfgs {
		scope, err := behavior.ValidateScope(c.Scope)
		if err != nil {
			return nil, fmt.Errorf("server: reading_state webhook %d invalid scope: %w", i, err)
		}
		if err := c.Endpoint.Validate(); err != nil {
			return nil, fmt.Errorf("server: reading_state webhook %d for scope %q: %w", i, scope, err)
		}
		if _, dup := eps[scope]; dup {
			return nil, fmt.Errorf("server: duplicate reading_state webhook for scope %q", scope)
		}
		eps[scope] = c.Endpoint
	}
	if dispatcher == nil {
		dispatcher = webhook.NewDispatcher(webhook.DispatcherConfig{Now: now})
	}
	if log == nil {
		log = slog.Default()
	}
	if now == nil {
		now = time.Now
	}
	return &readingStateWebhookEmitter{
		dispatcher: dispatcher,
		endpoints:  eps,
		log:        log,
		now:        now,
		sem:        make(chan struct{}, maxConcurrentReadingStateWebhooks),
	}, nil
}

func (em *readingStateWebhookEmitter) emitAsync(scope, eventType string, payload any) {
	if em == nil {
		return
	}
	ep, ok := em.endpoints[scope]
	if !ok {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		em.log.Warn("user-intelligence: reading_state webhook marshal failed", "scope", scope, "type", eventType, "err", err)
		return
	}
	ev := webhook.Event{
		ID:         newServerUUID(),
		Type:       eventType,
		Scope:      scope,
		OccurredAt: em.now().UTC(),
		Data:       raw,
	}
	em.wg.Add(1)
	go func() {
		defer em.wg.Done()
		select {
		case em.sem <- struct{}{}:
			defer func() { <-em.sem }()
		default:
			timer := time.NewTimer(webhook.DefaultTimeout)
			defer timer.Stop()
			select {
			case em.sem <- struct{}{}:
				defer func() { <-em.sem }()
			case <-timer.C:
				em.log.Warn("user-intelligence: reading_state webhook dropped (dispatcher saturated)", "scope", scope, "type", eventType)
				return
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), webhook.DefaultTimeout)
		defer cancel()
		if err := em.dispatcher.Deliver(ctx, ep, ev); err != nil {
			em.log.Warn("user-intelligence: reading_state webhook delivery failed", "scope", scope, "type", eventType, "err", err)
		}
	}()
}

func (em *readingStateWebhookEmitter) wait(ctx context.Context) error {
	if em == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		em.wg.Wait()
		close(done)
	}()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type readingStateFanoutSink struct {
	local   activity.ReadingStateStore
	host    activity.ReadingStateSink
	emitter *readingStateWebhookEmitter
}

func (f *readingStateFanoutSink) ApplyReadingStates(ctx context.Context, scope string, deltas []activity.ReadingStateDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	if f.local != nil {
		if err := f.local.ApplyReadingStates(ctx, scope, deltas); err != nil {
			return err
		}
	}
	if f.host != nil {
		if err := f.host.ApplyReadingStates(ctx, scope, deltas); err != nil {
			return err
		}
	}
	if f.emitter != nil {
		cp := make([]activity.ReadingStateDelta, len(deltas))
		copy(cp, deltas)
		f.emitter.emitAsync(scope, activity.WebhookEventReadingStateUpdated, map[string]any{
			"deltas": cp,
		})
	}
	return nil
}

func (s *Server) registerReadingStateRoutes(mux *http.ServeMux) {
	mux.Handle("GET /v1/reading-state", s.guard(s.handleListReadingState, RoleService, RoleAdmin))
	mux.Handle("DELETE /v1/reading-state/{content_id}", s.guard(s.handleDeleteReadingState, RoleService, RoleAdmin))
	mux.Handle("DELETE /v1/reading-state", s.guard(s.handleClearReadingState, RoleService, RoleAdmin))
	mux.Handle("GET /v1/reading-state/changes", s.guard(s.handleListReadingStateChanges, RoleService, RoleAdmin))
}

func (s *Server) dropReadingStateUser(scope, userID string, contentIDs ...uuid.UUID) {
	if s.readingState == nil {
		return
	}
	if uid, err := uuid.Parse(strings.TrimSpace(userID)); err == nil && uid != uuid.Nil {
		s.readingState.Drop(scope, uid, contentIDs...)
	}
}

func (s *Server) resolveReadingStateSubjects(ctx context.Context, scope, userID string) ([]uuid.UUID, error) {
	acct := activity.SubjectUUID(scope, userID, nil)
	if acct == uuid.Nil {
		return nil, nil
	}
	subjects := []uuid.UUID{acct}
	if byUser, ok := s.behavior.(activity.UserVisitorLinkLister); ok && byUser != nil {
		links, err := byUser.ListVisitorLinksByUser(ctx, scope, userID)
		if err != nil {
			return nil, err
		}
		for _, l := range links {
			if l.Account == acct && l.Anonymous != uuid.Nil {
				subjects = append(subjects, l.Anonymous)
			}
		}
	} else if lister, ok := s.behavior.(activity.VisitorLinkLister); ok && lister != nil {
		links, err := lister.ListVisitorLinks(ctx, scope, time.Time{})
		if err != nil {
			return nil, err
		}
		for _, l := range links {
			if l.Account == acct && l.Anonymous != uuid.Nil {
				subjects = append(subjects, l.Anonymous)
			}
		}
	}
	return subjects, nil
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
	if errors.Is(err, activity.ErrInvalid) || errors.Is(err, behavior.ErrInvalid) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	s.internal(w, r, "reading_state", err)
}

func (s *Server) handleListReadingState(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.readingStateStore == nil {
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

	page, err := s.readingStateStore.ListReadingState(r.Context(), key.scope, userID, opts)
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
	if s.readingStateStore == nil {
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
	cidUUID := activity.ContentUUID(key.scope, "", contentID)
	if cidUUID != uuid.Nil {
		s.dropReadingStateUser(key.scope, userID, cidUUID)
	}
	if err := s.readingStateStore.DeleteReadingState(r.Context(), key.scope, userID, contentID); err != nil {
		s.failReadingState(w, r, err)
		return
	}
	if s.activityForget != nil && cidUUID != uuid.Nil {
		subjects, serr := s.resolveReadingStateSubjects(r.Context(), key.scope, userID)
		if serr != nil {
			s.internal(w, r, "reading_state_forget_subjects", serr)
			return
		}
		if ferr := s.activityForget.Forget(r.Context(), key.scope, subjects, "", []uuid.UUID{cidUUID}); ferr != nil {
			s.internal(w, r, "reading_state_forget", ferr)
			return
		}
	}
	if s.rsWebhooks != nil {
		s.rsWebhooks.emitAsync(key.scope, activity.WebhookEventReadingStateDeleted, map[string]any{
			"user_id":    userID,
			"content_id": contentID,
		})
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleClearReadingState(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.readingStateStore == nil {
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
	s.dropReadingStateUser(key.scope, userID)
	deleted, err := s.readingStateStore.ClearReadingState(r.Context(), key.scope, userID, contentKind)
	if err != nil {
		s.failReadingState(w, r, err)
		return
	}
	if s.activityForget != nil {
		subjects, serr := s.resolveReadingStateSubjects(r.Context(), key.scope, userID)
		if serr != nil {
			s.internal(w, r, "reading_state_forget_subjects", serr)
			return
		}
		if ferr := s.activityForget.Forget(r.Context(), key.scope, subjects, contentKind, nil); ferr != nil {
			s.internal(w, r, "reading_state_forget", ferr)
			return
		}
	}
	if s.rsWebhooks != nil {
		payload := map[string]any{
			"user_id": userID,
			"cleared": true,
			"deleted": deleted,
		}
		if contentKind != "" {
			payload["content_kind"] = contentKind
		}
		s.rsWebhooks.emitAsync(key.scope, activity.WebhookEventReadingStateDeleted, payload)
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted})
}

func (s *Server) handleListReadingStateChanges(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.readingStateStore == nil {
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

	page, err := s.readingStateStore.ListReadingStateChanges(r.Context(), key.scope, opts)
	if err != nil {
		s.failReadingState(w, r, err)
		return
	}
	if page.Changes == nil {
		page.Changes = []activity.ReadingState{}
	}
	writeJSON(w, http.StatusOK, page)
}
