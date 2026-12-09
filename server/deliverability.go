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
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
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

func (s *Server) registerDeliverabilityRoutes(mux *http.ServeMux) {
	mux.Handle("POST /v1/deliverability/events", s.guard(s.handleRecordDeliverabilityEvents, RoleService, RoleIngest, RoleAdmin))
	mux.Handle("GET /v1/suppressions", s.guard(s.handleListSuppressions, RoleService, RoleAdmin))
	mux.Handle("POST /v1/suppressions/lift", s.guard(s.handleLiftSuppression, RoleService, RoleAdmin))
}

type deliverabilityBatchPayload struct {
	Events []DeliverabilityEvent `json:"events"`
}

func (s *Server) handleRecordDeliverabilityEvents(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.deliverability == nil {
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

	for i := range events {
		if _, err := normalizeDeliverabilityEvent(events[i]); err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
	}

	res, err := s.deliverability.RecordDeliverabilityEvents(r.Context(), key.scope, events)
	if err != nil {
		s.failDeliverability(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListSuppressions(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.deliverability == nil {
		s.handleNotConfigured("deliverability")(w, r, key)
		return
	}
	q := r.URL.Query()
	opts := outbox.ListSuppressionsOptions{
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

	items, err := s.deliverability.ListSuppressions(r.Context(), key.scope, opts)
	if err != nil {
		s.failDeliverability(w, r, err)
		return
	}
	if items == nil {
		items = []outbox.Suppression{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"suppressions": items})
}

func (s *Server) handleLiftSuppression(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.deliverability == nil {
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
	var req LiftSuppressionRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	if _, _, _, err := normalizeLiftRequest(req); err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}

	lifted, err := s.deliverability.LiftSuppression(r.Context(), key.scope, req)
	if err != nil {
		s.failDeliverability(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"lifted": lifted})
}

func (s *Server) failDeliverability(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, outbox.ErrInvalid) || errors.Is(err, profiles.ErrInvalid) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	s.internal(w, r, "deliverability", err)
}

type normalizedDeliverabilityEvent struct {
	kind    string
	channel string
	reason  string
	userID  string
	address string
	source  string
}

func normalizeDeliverabilityEvent(ev DeliverabilityEvent) (normalizedDeliverabilityEvent, error) {
	kind := strings.ToLower(strings.TrimSpace(ev.Kind))
	var defaultChannel, reason string
	switch kind {
	case DeliverabilityHardBounce:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonHardBounce
	case DeliverabilitySoftBounce:
		defaultChannel = outbox.ChannelEmail
	case DeliverabilitySpamComplaint:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonSpamComplaint
	case DeliverabilitySMSStop:
		defaultChannel, reason = outbox.ChannelSMS, outbox.ReasonSMSStop
	case DeliverabilitySMSStart:
		defaultChannel, reason = outbox.ChannelSMS, outbox.ReasonSMSStop
	case DeliverabilityUnsubscribe:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonUnsubscribe
	case DeliverabilityDiscordDMClosed:
		defaultChannel, reason = outbox.ChannelDiscordDM, outbox.ReasonDiscordDMClosed
	default:
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: unsupported deliverability event kind %q", outbox.ErrInvalid, ev.Kind)
	}

	ch := strings.ToLower(strings.TrimSpace(ev.Channel))
	if ch == "" {
		ch = defaultChannel
	}
	if !outbox.ValidChannel(ch) {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: invalid channel %q", outbox.ErrInvalid, ev.Channel)
	}
	if (kind == DeliverabilitySMSStop || kind == DeliverabilitySMSStart) && ch != outbox.ChannelSMS {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires channel sms", outbox.ErrInvalid, kind)
	}
	if kind == DeliverabilityDiscordDMClosed && ch != outbox.ChannelDiscordDM {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires channel discord_dm", outbox.ErrInvalid, kind)
	}

	var uid string
	if rawUID := strings.TrimSpace(ev.UserID); rawUID != "" {
		var err error
		uid, err = profiles.ValidateUserID(rawUID)
		if err != nil {
			return normalizedDeliverabilityEvent{}, err
		}
	}

	var addr string
	switch ch {
	case outbox.ChannelEmail:
		addr = strings.TrimSpace(ev.Email)
	case outbox.ChannelSMS:
		addr = strings.TrimSpace(ev.Phone)
		if addr != "" && !outbox.ValidE164(addr) {
			return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: phone must be E.164", outbox.ErrInvalid)
		}
	case outbox.ChannelDiscordDM:
		addr = strings.TrimSpace(ev.DiscordUserID)
		if addr != "" && !outbox.ValidDiscordUserID(addr) {
			return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: discord_user_id must be a 17-22 digit snowflake", outbox.ErrInvalid)
		}
	}

	if kind != DeliverabilitySoftBounce && uid == "" && addr == "" {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires user_id or channel address", outbox.ErrInvalid, kind)
	}

	source := strings.TrimSpace(ev.Source)
	if source == "" {
		source = "deliverability_" + kind
	}
	if len(source) > outbox.MaxSuppressionSourceBytes || !utf8.ValidString(source) || strings.ContainsRune(source, 0) {
		return normalizedDeliverabilityEvent{}, fmt.Errorf("%w: source must be <= %d valid UTF-8 bytes", outbox.ErrInvalid, outbox.MaxSuppressionSourceBytes)
	}

	return normalizedDeliverabilityEvent{
		kind:    kind,
		channel: ch,
		reason:  reason,
		userID:  uid,
		address: addr,
		source:  source,
	}, nil
}

func normalizeLiftRequest(req LiftSuppressionRequest) (channel, userID, address string, err error) {
	channel = strings.ToLower(strings.TrimSpace(req.Channel))
	if !outbox.ValidChannel(channel) {
		return "", "", "", fmt.Errorf("%w: channel must be email, sms, or discord_dm", outbox.ErrInvalid)
	}
	if rawUID := strings.TrimSpace(req.UserID); rawUID != "" {
		userID, err = profiles.ValidateUserID(rawUID)
		if err != nil {
			return "", "", "", err
		}
	}
	switch channel {
	case outbox.ChannelEmail:
		address = strings.TrimSpace(req.Email)
	case outbox.ChannelSMS:
		address = strings.TrimSpace(req.Phone)
		if address != "" && !outbox.ValidE164(address) {
			return "", "", "", fmt.Errorf("%w: phone must be E.164", outbox.ErrInvalid)
		}
	case outbox.ChannelDiscordDM:
		address = strings.TrimSpace(req.DiscordUserID)
		if address != "" && !outbox.ValidDiscordUserID(address) {
			return "", "", "", fmt.Errorf("%w: discord_user_id must be a 17-22 digit snowflake", outbox.ErrInvalid)
		}
	}
	if userID == "" && address == "" {
		return "", "", "", fmt.Errorf("%w: user_id or channel address is required", outbox.ErrInvalid)
	}
	if reason := strings.TrimSpace(req.Reason); reason != "" && !outbox.ValidSuppressionReason(reason) {
		return "", "", "", fmt.Errorf("%w: invalid suppression reason %q", outbox.ErrInvalid, req.Reason)
	}
	return channel, userID, address, nil
}

type pgDeliverabilityStore struct {
	pool     *pgxpool.Pool
	schema   string
	profiles *profilespg.Store
	outbox   *outbox.Outbox
}

func (s *pgDeliverabilityStore) RecordDeliverabilityEvents(ctx context.Context, scope string, events []DeliverabilityEvent) (DeliverabilityIngestResult, error) {
	if len(events) == 0 {
		return DeliverabilityIngestResult{}, nil
	}
	norm := make([]normalizedDeliverabilityEvent, len(events))
	for i, ev := range events {
		n, err := normalizeDeliverabilityEvent(ev)
		if err != nil {
			return DeliverabilityIngestResult{}, err
		}
		norm[i] = n
	}

	notifyStore, err := notifypg.New(s.pool, notifypg.Config{Schema: s.schema, Scope: scope})
	if err != nil {
		return DeliverabilityIngestResult{}, fmt.Errorf("server: init notify store for deliverability: %w", err)
	}

	var res DeliverabilityIngestResult
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for _, ev := range norm {
			switch ev.kind {
			case DeliverabilitySoftBounce:
				res.Ignored++
			case DeliverabilitySMSStart:
				n, lerr := s.outbox.LiftSuppressionTx(ctx, tx, scope, outbox.ChannelSMS, ev.userID, ev.address, outbox.ReasonSMSStop)
				if lerr != nil {
					return lerr
				}
				res.Lifted += int(n)
				res.Processed++
			default:
				if serr := s.outbox.SuppressTx(ctx, tx, scope, ev.channel, ev.userID, ev.address, ev.reason, ev.source); serr != nil {
					return serr
				}
				if ev.userID != "" {
					if rerr := s.profiles.RevokeChannelConsentTx(ctx, tx, scope, ev.userID, ev.channel, ev.source); rerr != nil {
						return rerr
					}
					if ev.channel == outbox.ChannelEmail {
						if merr := notifyStore.SetMarketingTx(ctx, tx, ev.userID, false); merr != nil {
							return merr
						}
					}
				}
				if _, cerr := s.outbox.CancelQueuedTx(ctx, tx, scope, ev.channel, ev.userID, ev.address, []string{outbox.ClassificationMarketing, outbox.ClassificationOutreach}, ev.reason); cerr != nil {
					return cerr
				}
				res.Suppressed++
				res.Processed++
			}
		}
		return nil
	})
	if err != nil {
		return DeliverabilityIngestResult{}, err
	}
	return res, nil
}

func (s *pgDeliverabilityStore) ListSuppressions(ctx context.Context, scope string, opts outbox.ListSuppressionsOptions) ([]outbox.Suppression, error) {
	return s.outbox.ListSuppressions(ctx, scope, opts)
}

func (s *pgDeliverabilityStore) LiftSuppression(ctx context.Context, scope string, req LiftSuppressionRequest) (int64, error) {
	ch, uid, addr, err := normalizeLiftRequest(req)
	if err != nil {
		return 0, err
	}
	return s.outbox.LiftSuppression(ctx, scope, ch, uid, addr, strings.TrimSpace(req.Reason))
}
