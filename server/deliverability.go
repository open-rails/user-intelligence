package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
)

// MaxDeliverabilityBatchSize bounds POST /v1/deliverability/events batches.
const MaxDeliverabilityBatchSize = 500

// Deliverability event kinds accepted by POST /v1/deliverability/events.
const (
	DeliverabilityHardBounce      = "hard_bounce"
	DeliverabilitySoftBounce      = "soft_bounce"
	DeliverabilitySpamComplaint   = "spam_complaint"
	DeliverabilitySMSStop         = "sms_stop"
	DeliverabilitySMSStart        = "sms_start"
	DeliverabilityUnsubscribe     = "unsubscribe"
	DeliverabilityDiscordDMClosed = "discord_dm_closed"
)

// DeliverabilityEvent is one provider/carrier deliverability feedback event.
type DeliverabilityEvent struct {
	Kind          string    `json:"kind"`
	Channel       string    `json:"channel,omitempty"`
	UserID        string    `json:"user_id,omitempty"`
	Email         string    `json:"email,omitempty"`
	Phone         string    `json:"phone,omitempty"`
	DiscordUserID string    `json:"discord_user_id,omitempty"`
	Source        string    `json:"source,omitempty"`
	OccurredAt    time.Time `json:"occurred_at,omitempty"`
}

// DeliverabilityIngestResult summarizes POST /v1/deliverability/events processing.
type DeliverabilityIngestResult struct {
	Processed  int `json:"processed"`
	Suppressed int `json:"suppressed"`
	Lifted     int `json:"lifted"`
	Ignored    int `json:"ignored"`
}

// LiftSuppressionRequest is the JSON body for POST /v1/suppressions/lift.
type LiftSuppressionRequest struct {
	Channel       string `json:"channel"`
	UserID        string `json:"user_id,omitempty"`
	Email         string `json:"email,omitempty"`
	Phone         string `json:"phone,omitempty"`
	DiscordUserID string `json:"discord_user_id,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

// DeliverabilityStore persists deliverability events and manages the
// suppression ledger for /v1/deliverability/events and /v1/suppressions*.
type DeliverabilityStore interface {
	RecordDeliverabilityEvents(ctx context.Context, scope string, events []DeliverabilityEvent) (DeliverabilityIngestResult, error)
	ListSuppressions(ctx context.Context, scope string, opts outbox.ListSuppressionsOptions) ([]outbox.Suppression, error)
	LiftSuppression(ctx context.Context, scope string, req LiftSuppressionRequest) (int64, error)
}

func toClientDeliverabilityEvent(ev DeliverabilityEvent) client.DeliverabilityEvent {
	return client.DeliverabilityEvent{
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

func fromClientDeliverabilityEvent(ev client.DeliverabilityEvent) DeliverabilityEvent {
	return DeliverabilityEvent{
		Kind:          string(ev.Kind),
		Channel:       ev.Channel,
		UserID:        ev.UserID,
		Email:         ev.Email,
		Phone:         ev.Phone,
		DiscordUserID: ev.DiscordUserID,
		Source:        ev.Source,
		OccurredAt:    ev.OccurredAt,
	}
}

type serverDeliverabilityAdapter struct {
	store DeliverabilityStore
}

func (a *serverDeliverabilityAdapter) RecordDeliverabilityEvents(ctx context.Context, scope string, events []client.DeliverabilityEvent) (client.DeliverabilityIngestResult, error) {
	srvEvents := make([]DeliverabilityEvent, len(events))
	for i, ev := range events {
		srvEvents[i] = fromClientDeliverabilityEvent(ev)
	}
	res, err := a.store.RecordDeliverabilityEvents(ctx, scope, srvEvents)
	if err != nil {
		return client.DeliverabilityIngestResult{}, err
	}
	return client.DeliverabilityIngestResult{
		Processed:  res.Processed,
		Suppressed: res.Suppressed,
		Lifted:     res.Lifted,
		Ignored:    res.Ignored,
	}, nil
}

func (a *serverDeliverabilityAdapter) ListSuppressions(ctx context.Context, scope string, opts client.ListSuppressionsOptions) ([]client.Suppression, error) {
	rows, err := a.store.ListSuppressions(ctx, scope, outbox.ListSuppressionsOptions{
		Channel:       opts.Channel,
		UserID:        opts.UserID,
		Reason:        opts.Reason,
		IncludeLifted: opts.IncludeLifted,
		Limit:         opts.Limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]client.Suppression, len(rows))
	for i, r := range rows {
		out[i] = client.Suppression{
			ID:              r.ID,
			Scope:           r.Scope,
			Channel:         r.Channel,
			UserID:          r.UserID,
			DestinationHash: r.DestinationHash,
			Reason:          r.Reason,
			Source:          r.Source,
			CreatedAt:       r.CreatedAt,
			LiftedAt:        r.LiftedAt,
		}
	}
	return out, nil
}

func (a *serverDeliverabilityAdapter) LiftSuppression(ctx context.Context, scope string, req client.LiftSuppressionRequest) (int64, error) {
	return a.store.LiftSuppression(ctx, scope, LiftSuppressionRequest{
		Channel:       req.Channel,
		UserID:        req.UserID,
		Email:         req.Email,
		Phone:         req.Phone,
		DiscordUserID: req.DiscordUserID,
		Reason:        req.Reason,
	})
}

// Package-private helpers forwarding to embedded normalization (used by tests).
type normalizedDeliverabilityEvent struct {
	kind    string
	channel string
	reason  string
	userID  string
	address string
	source  string
}

func normalizeDeliverabilityEvent(ev DeliverabilityEvent) (normalizedDeliverabilityEvent, error) {
	n, err := embedded.NormalizeDeliverabilityEvent(toClientDeliverabilityEvent(ev))
	if err != nil {
		return normalizedDeliverabilityEvent{}, err
	}
	return normalizedDeliverabilityEvent{
		kind:    string(n.Kind),
		channel: n.Channel,
		reason:  n.Reason,
		userID:  n.UserID,
		address: n.Address,
		source:  n.Source,
	}, nil
}

func normalizeLiftRequest(req LiftSuppressionRequest) (channel, userID, address string, err error) {
	return embedded.NormalizeLiftRequest(client.LiftSuppressionRequest{
		Channel:       req.Channel,
		UserID:        req.UserID,
		Email:         req.Email,
		Phone:         req.Phone,
		DiscordUserID: req.DiscordUserID,
		Reason:        req.Reason,
	})
}

func (s *Server) registerDeliverabilityRoutes(mux *http.ServeMux) {
	mux.Handle("POST /v1/deliverability/events", s.guard(s.handleRecordDeliverabilityEvents, RoleService, RoleIngest, RoleAdmin))
	mux.Handle("GET /v1/suppressions", s.guard(s.handleListSuppressions, RoleService, RoleAdmin))
	mux.Handle("POST /v1/suppressions/lift", s.guard(s.handleLiftSuppression, RoleService, RoleAdmin))
}

type deliverabilityBatchPayload struct {
	Events []DeliverabilityEvent `json:"events"`
}

func (s *Server) handleRecordDeliverabilityEvents(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Deliverability() == nil {
		s.handleNotConfigured("deliverability")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil || probe == nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON request body")
		return
	}

	var events []DeliverabilityEvent
	if _, isBatch := probe["events"]; isBatch {
		var batchReq deliverabilityBatchPayload
		if !decodeStrictJSON(w, raw, &batchReq) {
			return
		}
		if len(batchReq.Events) == 0 {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "events must be non-empty")
			return
		}
		if len(batchReq.Events) > MaxDeliverabilityBatchSize {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "events exceeds maximum batch size")
			return
		}
		events = batchReq.Events
	} else {
		var single DeliverabilityEvent
		if !decodeStrictJSON(w, raw, &single) {
			return
		}
		events = []DeliverabilityEvent{single}
	}

	clientEvents := make([]client.DeliverabilityEvent, len(events))
	for i := range events {
		ce := toClientDeliverabilityEvent(events[i])
		if _, err := embedded.NormalizeDeliverabilityEvent(ce); err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		clientEvents[i] = ce
	}

	res, err := s.engine.Scope(key.scope).RecordDeliverabilityEvents(r.Context(), clientEvents...)
	if err != nil {
		s.failDeliverability(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListSuppressions(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Deliverability() == nil {
		s.handleNotConfigured("deliverability")(w, r, key)
		return
	}
	q := r.URL.Query()
	opts := client.ListSuppressionsOptions{
		Channel: strings.TrimSpace(q.Get("channel")),
		UserID:  strings.TrimSpace(q.Get("user_id")),
		Reason:  strings.TrimSpace(q.Get("reason")),
	}
	if opts.Channel != "" && !outbox.ValidChannel(opts.Channel) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "channel must be email, sms, or discord_dm")
		return
	}
	if opts.UserID != "" {
		uid, err := profiles.ValidateUserID(opts.UserID)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		opts.UserID = uid
	}
	if opts.Reason != "" && !outbox.ValidSuppressionReason(opts.Reason) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "invalid suppression reason")
		return
	}
	if raw := strings.TrimSpace(q.Get("include_lifted")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "include_lifted must be true or false")
			return
		}
		opts.IncludeLifted = b
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > outbox.MaxSuppressionsLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, fmt.Sprintf("limit must be 1-%d", outbox.MaxSuppressionsLimit))
			return
		}
		opts.Limit = n
	}

	items, err := s.engine.Scope(key.scope).ListSuppressions(r.Context(), opts)
	if err != nil {
		s.failDeliverability(w, r, err)
		return
	}
	if items == nil {
		items = []client.Suppression{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"suppressions": items})
}

func (s *Server) handleLiftSuppression(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Deliverability() == nil {
		s.handleNotConfigured("deliverability")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req client.LiftSuppressionRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	if _, _, _, err := embedded.NormalizeLiftRequest(req); err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}

	lifted, err := s.engine.Scope(key.scope).LiftSuppression(r.Context(), req)
	if err != nil {
		s.failDeliverability(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"lifted": lifted})
}

func (s *Server) failDeliverability(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, embedded.ErrNotConfigured) {
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "deliverability subsystem is not configured")
		return
	}
	if errors.Is(err, outbox.ErrInvalid) || errors.Is(err, profiles.ErrInvalid) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	s.internal(w, r, "deliverability", err)
}
