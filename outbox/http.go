package outbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/internal/httpx"
)

// Error codes on the wire: {"error":{"code":…,"message":…}}.
const (
	CodeUnauthenticated = "unauthenticated"
	CodeForbidden       = "forbidden"
	CodeNotFound        = "not_found"
	CodeInvalidRequest  = hnotify.CodeInvalidRequest
	CodeInternal        = "internal_error"
)

const trackingCacheControl = "no-store, no-cache, must-revalidate, private"

// Operator identifies an authorized staff/operator caller and the tenant scope
// they are permitted to inspect.
type Operator struct {
	Scope string
}

// IdentifyOperator authenticates and authorizes an operator analytics request.
// Return an error wrapping ErrUnauthenticated (401) or ErrForbidden (403); any
// other non-nil error answers 500.
type IdentifyOperator func(*http.Request) (Operator, error)

// AnalyticsHandlerOption configures Outbox.AnalyticsHandler.
type AnalyticsHandlerOption func(*analyticsHandler)

// WithAnalyticsJourneySchema sets the PostgreSQL schema containing
// journey_events for conversion attribution on analytics requests.
func WithAnalyticsJourneySchema(schema string) AnalyticsHandlerOption {
	return func(h *analyticsHandler) {
		h.journeySchema = strings.TrimSpace(schema)
	}
}

// WithAnalyticsAttribution configures a custom AttributionQuery for conversion
// attribution on analytics requests.
func WithAnalyticsAttribution(q AttributionQuery) AnalyticsHandlerOption {
	return func(h *analyticsHandler) {
		h.attribution = q
	}
}

// WithAnalyticsConversionEvents sets the default conversion event names used
// when a request omits conversion_events.
func WithAnalyticsConversionEvents(events ...string) AnalyticsHandlerOption {
	return func(h *analyticsHandler) {
		if len(events) > 0 {
			h.conversionEvents = append([]string(nil), events...)
		}
	}
}

// WithAnalyticsAttributionWindow sets the default conversion attribution window
// used when a request omits attribution_window_days.
func WithAnalyticsAttributionWindow(d time.Duration) AnalyticsHandlerOption {
	return func(h *analyticsHandler) {
		if d > 0 {
			h.attributionWindow = d
		}
	}
}

// WithAnalyticsLogger overrides the logger used for internal handler failures.
func WithAnalyticsLogger(log *slog.Logger) AnalyticsHandlerOption {
	return func(h *analyticsHandler) {
		if log != nil {
			h.log = log
		}
	}
}

// TrackingHandler serves the public signed email tracking endpoints relative to
// where the host mounts it (http.StripPrefix):
//
//	GET /t/o/{token}.gif  records an email open and returns a 1x1 transparent GIF
//	GET /t/c/{token}      records a CTA click and 302-redirects to the stored link
//
// Both routes authenticate strictly via HMAC-signed opaque tokens. Click
// redirects never accept target URLs from query parameters.
func (o *Outbox) TrackingHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /t/o/{token}", o.handleOpenPixel)
	mux.HandleFunc("GET /t/c/{token}", o.handleClickRedirect)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyJSONError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
	return mux
}

func (o *Outbox) handleOpenPixel(w http.ResponseWriter, r *http.Request) {
	setTrackingHeaders(w)
	signed, ok := strings.CutSuffix(r.PathValue("token"), ".gif")
	if !ok || signed == "" {
		replyJSONError(w, http.StatusNotFound, CodeNotFound, "no such route")
		return
	}
	if o.tracker == nil {
		replyJSONError(w, http.StatusNotFound, CodeNotFound, "tracking is not enabled")
		return
	}
	if r.Method == http.MethodHead {
		if _, ok := o.tracker.verify(trackingPurposeOpen, signed); !ok {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "invalid tracking token")
			return
		}
		w.Header().Set("Content-Type", "image/gif")
		w.Header().Set("Content-Length", strconv.Itoa(len(transparentGIF)))
		w.WriteHeader(http.StatusOK)
		return
	}
	if _, err := o.RecordOpen(r.Context(), signed); err != nil {
		if errors.Is(err, ErrInvalidToken) {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "invalid tracking token")
			return
		}
		o.log.WarnContext(r.Context(), "outbox: record email open failed", "error", err)
	}
	w.Header().Set("Content-Type", "image/gif")
	w.Header().Set("Content-Length", strconv.Itoa(len(transparentGIF)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(transparentGIF)
}

func (o *Outbox) handleClickRedirect(w http.ResponseWriter, r *http.Request) {
	setTrackingHeaders(w)
	if o.tracker == nil {
		replyJSONError(w, http.StatusNotFound, CodeNotFound, "tracking is not enabled")
		return
	}
	signed := r.PathValue("token")
	var (
		dest string
		err  error
	)
	if r.Method == http.MethodHead {
		dest, err = o.lookupClickDestination(r.Context(), signed)
	} else {
		dest, err = o.RecordClick(r.Context(), signed)
	}
	switch {
	case errors.Is(err, ErrInvalidToken):
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "invalid tracking token")
		return
	case errors.Is(err, ErrNotFound):
		replyJSONError(w, http.StatusNotFound, CodeNotFound, "tracking link not found")
		return
	case err != nil:
		o.log.ErrorContext(r.Context(), "outbox: record email click failed", "error", err)
		replyJSONError(w, http.StatusInternalServerError, CodeInternal, "tracking redirect failed")
		return
	}
	w.Header().Set("Location", dest)
	w.WriteHeader(http.StatusFound)
}

func setTrackingHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", trackingCacheControl)
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

// AnalyticsHandler serves the operator-facing outreach delivery analytics,
// history, held-queue lifecycle, category dedupe, inbound reply, and thread
// routes relative to where the host mounts it (http.StripPrefix):
//
//	GET  /summary                 ?range=7d|30d|90d|all&since=&before=&channel=&category=&attribution_window_days=&conversion_events=&recent_failures_limit=
//	GET  /deliveries              ?user_id=&channel=&category=&status=&since=&before=&limit=&cursor=
//	POST /deliveries/release      {"ids":[...]} or {"all":true,"channel":...,"category":...,"user_id":...,"since":...,"before":...,"limit":...}
//	POST /deliveries/discard      {"ids":[...],"reason":...}
//	POST /categories/check        {"category":...,"user_ids":[...]}
//	POST /inbound                 InboundMessageRequest JSON
//	GET  /users/{user_id}/history ?thread_id=&category=&channel=&direction=&since=&before=&limit=&cursor=&order=desc|asc
//	GET  /threads/{thread_id}     ?limit=&cursor=&order=asc|desc
//
// Mount this handler behind the host's staff/operator authentication via
// identify; never expose it to regular end users.
func (o *Outbox) AnalyticsHandler(identify IdentifyOperator, opts ...AnalyticsHandlerOption) http.Handler {
	if identify == nil {
		panic("outbox: AnalyticsHandler needs an IdentifyOperator function")
	}
	h := &analyticsHandler{
		outbox:   o,
		identify: identify,
		log:      o.log,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /summary", h.summary)
	mux.HandleFunc("GET /deliveries", h.deliveries)
	mux.HandleFunc("POST /deliveries/release", h.releaseDeliveries)
	mux.HandleFunc("POST /deliveries/discard", h.discardDeliveries)
	mux.HandleFunc("POST /categories/check", h.checkNotifiedCategory)
	mux.HandleFunc("POST /inbound", h.recordInboundMessage)
	mux.HandleFunc("GET /users/{user_id}/history", h.userHistory)
	mux.HandleFunc("GET /threads/{thread_id}", h.getThread)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyJSONError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
	return mux
}

type analyticsHandler struct {
	outbox            *Outbox
	identify          IdentifyOperator
	journeySchema     string
	attribution       AttributionQuery
	conversionEvents  []string
	attributionWindow time.Duration
	log               *slog.Logger
}

func (h *analyticsHandler) resolveOperator(w http.ResponseWriter, r *http.Request) (Operator, bool) {
	op, err := h.identify(r)
	if !httpx.HandleAuthError(w, err, ErrUnauthenticated, ErrForbidden, func(opName string, e error) { h.internal(w, r, opName, e) }) {
		return Operator{}, false
	}
	if !validScope(op.Scope) {
		h.internal(w, r, "identify", errors.New("operator has invalid scope"))
		return Operator{}, false
	}
	return op, true
}

func (h *analyticsHandler) summary(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}

	opts, err := h.parseSummaryOptions(r)
	if err != nil {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	scoped, err := h.outbox.ForScope(op.Scope)
	if err != nil {
		h.internal(w, r, "scope", err)
		return
	}
	res, err := scoped.Summary(r.Context(), opts)
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		h.internal(w, r, "summary", err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *analyticsHandler) deliveries(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	opts := ListDeliveriesOptions{
		UserID:   strings.TrimSpace(q.Get("user_id")),
		Channel:  strings.TrimSpace(q.Get("channel")),
		Category: strings.TrimSpace(q.Get("category")),
		Status:   strings.TrimSpace(q.Get("status")),
		Cursor:   strings.TrimSpace(q.Get("cursor")),
	}
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "since must be an RFC3339 timestamp")
			return
		}
		opts.Since = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("before")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "before must be an RFC3339 timestamp")
			return
		}
		opts.Before = t.UTC()
	}
	limit, err := httpx.ParseOptionalBoundedInt("limit", q.Get("limit"), 1, 100)
	if err != nil {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	opts.Limit = limit

	scoped, err := h.outbox.ForScope(op.Scope)
	if err != nil {
		h.internal(w, r, "scope", err)
		return
	}
	page, err := scoped.ListDeliveries(r.Context(), opts)
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		h.internal(w, r, "deliveries", err)
		return
	}
	if page.Items == nil {
		page.Items = []Record{}
	}
	writeJSON(w, http.StatusOK, page)
}

type releaseDeliveriesRequest struct {
	IDs      []string  `json:"ids,omitempty"`
	All      bool      `json:"all,omitempty"`
	Channel  string    `json:"channel,omitempty"`
	Category string    `json:"category,omitempty"`
	UserID   string    `json:"user_id,omitempty"`
	Since    time.Time `json:"since,omitempty"`
	Before   time.Time `json:"before,omitempty"`
	Limit    int       `json:"limit,omitempty"`
}

type discardDeliveriesRequest struct {
	IDs    []string `json:"ids"`
	Reason string   `json:"reason,omitempty"`
}

const maxOperatorBodyBytes = 1 << 20

func decodeOperatorJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	if ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
		if err != nil || mediaType != "application/json" {
			replyJSONError(w, http.StatusUnsupportedMediaType, CodeInvalidRequest, "Content-Type must be application/json")
			return false
		}
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxOperatorBodyBytes+1))
	if err != nil {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "failed to read request body")
		return false
	}
	if len(raw) > maxOperatorBodyBytes {
		replyJSONError(w, http.StatusRequestEntityTooLarge, CodeInvalidRequest, "request body too large")
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON request body")
		return false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "unexpected trailing JSON data")
		return false
	}
	return true
}

func (h *analyticsHandler) releaseDeliveries(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	var req releaseDeliveriesRequest
	if !decodeOperatorJSON(w, r, &req) {
		return
	}
	hasFilters := strings.TrimSpace(req.Channel) != "" ||
		strings.TrimSpace(req.Category) != "" ||
		strings.TrimSpace(req.UserID) != "" ||
		!req.Since.IsZero() ||
		!req.Before.IsZero() ||
		req.Limit != 0
	if req.All && len(req.IDs) > 0 {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "ids and all cannot both be set")
		return
	}
	if !req.All && len(req.IDs) == 0 {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "ids must be non-empty or all must be true")
		return
	}
	if !req.All && hasFilters {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "filter fields require all=true")
		return
	}

	var (
		released int64
		err      error
	)
	if req.All {
		released, err = h.outbox.ReleaseAll(r.Context(), op.Scope, ReleaseFilter{
			Channel:  req.Channel,
			Category: req.Category,
			UserID:   req.UserID,
			Since:    req.Since,
			Before:   req.Before,
			Limit:    req.Limit,
		})
	} else {
		released, err = h.outbox.Release(r.Context(), op.Scope, req.IDs)
	}
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		h.internal(w, r, "release_deliveries", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"released": released})
}

func (h *analyticsHandler) discardDeliveries(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	var req discardDeliveriesRequest
	if !decodeOperatorJSON(w, r, &req) {
		return
	}
	discarded, err := h.outbox.Discard(r.Context(), op.Scope, req.IDs, req.Reason)
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		h.internal(w, r, "discard_deliveries", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"discarded": discarded})
}

type checkNotifiedCategoryRequest struct {
	Category string   `json:"category"`
	UserIDs  []string `json:"user_ids"`
}

func (h *analyticsHandler) checkNotifiedCategory(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	var req checkNotifiedCategoryRequest
	if !decodeOperatorJSON(w, r, &req) {
		return
	}
	notified, err := h.outbox.CheckNotifiedCategory(r.Context(), op.Scope, req.Category, req.UserIDs)
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		h.internal(w, r, "check_notified_category", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"category": strings.TrimSpace(req.Category),
		"notified": notified,
	})
}

func (h *analyticsHandler) recordInboundMessage(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	var req InboundMessageRequest
	if !decodeOperatorJSON(w, r, &req) {
		return
	}
	res, err := h.outbox.RecordInboundMessage(r.Context(), op.Scope, req)
	if err != nil {
		if errors.Is(err, ErrInvalid) || errors.Is(err, ErrInvalidToken) {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		h.internal(w, r, "record_inbound_message", err)
		return
	}
	status := http.StatusOK
	if res.Created {
		status = http.StatusCreated
	}
	writeJSON(w, status, res)
}

func (h *analyticsHandler) userHistory(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	opts := ListUserHistoryOptions{
		Scope:     op.Scope,
		UserID:    strings.TrimSpace(r.PathValue("user_id")),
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
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "since must be an RFC3339 timestamp")
			return
		}
		opts.Since = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("before")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, "before must be an RFC3339 timestamp")
			return
		}
		opts.Before = t.UTC()
	}
	limit, err := httpx.ParseOptionalBoundedInt("limit", q.Get("limit"), 1, 100)
	if err != nil {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	opts.Limit = limit

	page, err := h.outbox.ListUserHistory(r.Context(), opts)
	if err != nil {
		if errors.Is(err, ErrInvalid) {
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
		h.internal(w, r, "user_history", err)
		return
	}
	if page.Items == nil {
		page.Items = []CommunicationMessage{}
	}
	writeJSON(w, http.StatusOK, page)
}

func (h *analyticsHandler) getThread(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	limit, err := httpx.ParseOptionalBoundedInt("limit", q.Get("limit"), 1, 100)
	if err != nil {
		replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	th, err := h.outbox.GetThread(r.Context(), GetThreadOptions{Scope: op.Scope, ThreadID: r.PathValue("thread_id"),
		Limit: limit, Cursor: q.Get("cursor"), Order: q.Get("order")})
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalid):
			replyJSONError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		case errors.Is(err, ErrNotFound):
			replyJSONError(w, http.StatusNotFound, CodeNotFound, "thread not found")
		default:
			h.internal(w, r, "get_thread", err)
		}
		return
	}
	writeJSON(w, http.StatusOK, th)
}

func (h *analyticsHandler) parseSummaryOptions(r *http.Request) (SummaryOptions, error) {
	q := r.URL.Query()
	opts := SummaryOptions{
		Channel:           strings.TrimSpace(q.Get("channel")),
		Category:          strings.TrimSpace(q.Get("category")),
		JourneySchema:     h.journeySchema,
		Attribution:       h.attribution,
		AttributionWindow: h.attributionWindow,
		ConversionEvents:  h.conversionEvents,
	}
	since, before, _, err := httpx.ParseWindow(q.Get("range"), q.Get("since"), q.Get("before"), h.outbox.cfg.Now(), httpx.WindowSpec{
		StartParam:        "since",
		EndParam:          "before",
		AllowRangeWithEnd: true,
		AllowAll:          true,
		MaxRange:          MaxSummaryRange,
		TimeLayout:        time.RFC3339,
	})
	if err != nil {
		return SummaryOptions{}, err
	}
	opts.Since = since
	opts.Before = before
	if days, err := httpx.ParseOptionalBoundedInt("attribution_window_days", q.Get("attribution_window_days"), 1, 90); err != nil {
		return SummaryOptions{}, err
	} else if days > 0 {
		opts.AttributionWindow = time.Duration(days) * 24 * time.Hour
	}
	if v := strings.TrimSpace(q.Get("conversion_events")); v != "" {
		parts := strings.Split(v, ",")
		events := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				events = append(events, p)
			}
		}
		if len(events) == 0 {
			return SummaryOptions{}, errors.New("conversion_events must not be empty")
		}
		if len(events) > MaxConversionEvents {
			return SummaryOptions{}, errors.New("at most 20 conversion_events are allowed")
		}
		opts.ConversionEvents = events
	}
	if n, err := httpx.ParseOptionalBoundedInt("recent_failures_limit", q.Get("recent_failures_limit"), 1, MaxRecentFailuresLimit); err != nil {
		return SummaryOptions{}, err
	} else if n > 0 {
		opts.RecentFailuresLimit = n
	}
	return opts, nil
}

func (h *analyticsHandler) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	httpx.WriteInternalError(w, r, h.log, "outbox analytics request failed", op, "email analytics request failed", err)
}

func replyJSONError(w http.ResponseWriter, status int, code, message string) {
	httpx.WriteError(w, status, code, message)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	httpx.WriteJSON(w, status, v)
}
