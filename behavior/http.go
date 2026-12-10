package behavior

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Viewer is who a behavior HTTP request belongs to, as determined by the host.
// UserID is optional on POST /events (for anonymous visitors with anonymous_id)
// and required on POST /identify. Country and DeviceClass may be populated
// server-side from trusted edge proxies and coarse UA classification.
type Viewer struct {
	Scope       string
	UserID      string
	Country     string
	DeviceClass string
}

// Identify resolves the tenant scope, optional signed-in user ID, and optional
// edge-derived Country / DeviceClass for a request. Return an error wrapping
// ErrUnauthenticated to reject the request with 401; any other non-nil error
// answers 500.
type Identify func(r *http.Request) (Viewer, error)

// Recorder is the persistence subset used by the behavior HTTP handler.
// *postgres.Store implements Recorder.
type Recorder interface {
	Record(ctx context.Context, in EventInput) (Event, error)
	Identify(ctx context.Context, scope, userID, visitorToken string) (int64, error)
}

// Body limits enforced by the behavior HTTP handler.
const (
	MaxEventBodyBytes    = 16 << 10
	MaxIdentifyBodyBytes = 4 << 10
)

// Error codes on the wire: {"error":{"code":…,"message":…}}.
const (
	CodeUnauthenticated = "unauthenticated"
	CodeForbidden       = "forbidden"
	CodeNotFound        = "not_found"
	CodeInvalidRequest  = "invalid_request"
	CodeTooLarge        = "payload_too_large"
	CodeUnsupported     = "unsupported_media_type"
	CodeInternal        = "internal_error"
)

// EventRouter intercepts validated browser events on POST /events before
// persistence in the Recorder. All registered routers run in order; if any
// returns an error the request fails, and if any returns handled=true the
// event is not written to the Recorder (202 Accepted is still returned).
//
// High-volume content activity routers (such as activity.WithActivityWriter
// and activity.WithReadingStateExtractor) use this hook to divert content
// activity to ClickHouse while leaving CRM/funnel events in PostgreSQL.
type EventRouter func(ctx context.Context, in EventInput, validated Event) (handled bool, err error)

// HandlerOption configures Handler.
type HandlerOption func(*httpHandler)

// WithLogger sets the logger for internal handler failures.
func WithLogger(log *slog.Logger) HandlerOption {
	return func(h *httpHandler) {
		if log != nil {
			h.log = log
		}
	}
}

// WithNow overrides the clock used for routed events; nil uses time.Now.
func WithNow(now func() time.Time) HandlerOption {
	return func(h *httpHandler) {
		if now != nil {
			h.now = now
		}
	}
}

// WithEventRouter registers an optional event router invoked on POST /events
// before writing to the Recorder.
func WithEventRouter(router EventRouter) HandlerOption {
	return func(h *httpHandler) {
		if router != nil {
			h.routers = append(h.routers, router)
		}
	}
}

// WithEventSchema configures the declarative event schema enforced on browser
// POST /events (rejecting ServerOnly events with 403 forbidden and, when Strict
// is true, unregistered events with 400 invalid_request). Nil uses DefaultSchema().
func WithEventSchema(schema *Schema) HandlerOption {
	return func(h *httpHandler) {
		if schema != nil {
			h.schema = schema
		}
	}
}

// WithEventSchemaRegistry configures a per-scope SchemaRegistry enforced on
// browser POST /events. Takes precedence over WithEventSchema when non-nil.
func WithEventSchemaRegistry(reg *SchemaRegistry) HandlerOption {
	return func(h *httpHandler) {
		if reg != nil {
			h.schemaReg = reg
		}
	}
}

// Handler serves the customer behavioral event routes relative to where the
// host mounts it (http.StripPrefix):
//
//	POST /events    records one behavioral event with server-derived auth identity (202 Accepted)
//	POST /identify  stitches a high-entropy anonymous_id to the signed-in user (204 No Content)
func Handler(store Recorder, identify Identify, opts ...HandlerOption) http.Handler {
	if store == nil {
		panic("behavior: Handler needs a Recorder store")
	}
	if identify == nil {
		panic("behavior: Handler needs an Identify function")
	}
	h := &httpHandler{store: store, identify: identify, log: slog.Default(), now: time.Now}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", h.recordEvent)
	mux.HandleFunc("POST /identify", h.identifyVisitor)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
	return mux
}

type httpHandler struct {
	store     Recorder
	identify  Identify
	log       *slog.Logger
	now       func() time.Time
	routers   []EventRouter
	schema    *Schema
	schemaReg *SchemaRegistry
}

type eventRequest struct {
	Event             Kind           `json:"event"`
	AnonymousID       string         `json:"anonymous_id"`
	ItemID            string         `json:"item_id"`
	Subject           *Subject       `json:"subject"`
	Surface           string         `json:"surface"`
	Value             *float64       `json:"value"`
	ValueCurrency     string         `json:"value_currency"`
	IdempotencyKey    string         `json:"idempotency_key"`
	RequestID         string         `json:"request_id"`
	Position          *int           `json:"position"`
	ResultCount       *int           `json:"result_count"`
	Path              string         `json:"path"`
	ProductKey        string         `json:"product_key"`
	CheckoutSessionID string         `json:"checkout_session_id"`
	UTMSource         string         `json:"utm_source"`
	UTMMedium         string         `json:"utm_medium"`
	UTMCampaign       string         `json:"utm_campaign"`
	Referrer          string         `json:"referrer"`
	Affiliate         string         `json:"affiliate"`
	DeviceClass       string         `json:"device_class"`
	Country           string         `json:"country"`
	Properties        map[string]any `json:"properties"`
}

type identifyRequest struct {
	AnonymousID string `json:"anonymous_id"`
}

type acceptedResponse struct {
	ID         string    `json:"id"`
	OccurredAt time.Time `json:"occurred_at"`
}

func (h *httpHandler) resolveViewer(w http.ResponseWriter, r *http.Request) (Viewer, bool) {
	v, err := h.identify(r)
	switch {
	case errors.Is(err, ErrUnauthenticated):
		replyError(w, http.StatusUnauthorized, CodeUnauthenticated, "sign in first")
		return v, false
	case err != nil:
		h.internal(w, r, "identify", err)
		return v, false
	case strings.TrimSpace(v.Scope) == "":
		h.internal(w, r, "identify", errors.New("viewer has no scope"))
		return v, false
	}
	if v.UserID != "" {
		id, err := ValidateUserID(v.UserID)
		if err != nil {
			h.internal(w, r, "identify", err)
			return v, false
		}
		v.UserID = id
	}
	return v, true
}

func (h *httpHandler) recordEvent(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r, MaxEventBodyBytes, "event exceeds its bound")
	if !ok {
		return
	}
	var req eventRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	if strings.TrimSpace(req.CheckoutSessionID) != "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "checkout_session_id is server-only")
		return
	}
	sc, err := h.eventSchemaForScope(r.Context(), v.Scope)
	if err != nil {
		h.internal(w, r, "event_schema", err)
		return
	}
	if _, err := sc.CheckIngest(req.Event, true); err != nil {
		h.fail(w, r, err)
		return
	}
	if req.AnonymousID != "" {
		if _, err := ValidateVisitorToken(req.AnonymousID); err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		}
	}
	if v.UserID == "" && req.AnonymousID == "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "event requires authenticated user or anonymous_id")
		return
	}
	country := strings.TrimSpace(v.Country)
	if country == "" {
		country = req.Country
	}
	deviceClass := strings.TrimSpace(v.DeviceClass)
	if deviceClass == "" {
		deviceClass = req.DeviceClass
	}
	signedIn := v.UserID != ""
	in := EventInput{
		Scope:                  v.Scope,
		Event:                  req.Event,
		UserID:                 v.UserID,
		AnonymousID:            req.AnonymousID,
		ItemID:                 req.ItemID,
		Subject:                req.Subject,
		Surface:                req.Surface,
		Value:                  req.Value,
		ValueCurrency:          req.ValueCurrency,
		IdempotencyKey:         req.IdempotencyKey,
		RequestID:              req.RequestID,
		Position:               req.Position,
		ResultCount:            req.ResultCount,
		SignedIn:               signedIn,
		Country:                country,
		DeviceClass:            deviceClass,
		Path:                   req.Path,
		ProductKey:             req.ProductKey,
		UTMSource:              req.UTMSource,
		UTMMedium:              req.UTMMedium,
		UTMCampaign:            req.UTMCampaign,
		Referrer:               req.Referrer,
		Affiliate:              req.Affiliate,
		Properties:             req.Properties,
		SkipVisitorLinkResolve: !signedIn,
	}
	if len(h.routers) > 0 {
		validated, err := Validate(in)
		if err != nil {
			h.fail(w, r, err)
			return
		}
		if validated.ID == "" {
			validated.ID = newEventID()
		}
		if validated.OccurredAt.IsZero() {
			validated.OccurredAt = h.now().UTC().Truncate(time.Microsecond)
		}
		handled := false
		for _, router := range h.routers {
			ok, err := router(r.Context(), in, validated)
			if err != nil {
				h.fail(w, r, err)
				return
			}
			if ok {
				handled = true
			}
		}
		if handled {
			writeJSON(w, http.StatusAccepted, acceptedResponse{
				ID:         validated.ID,
				OccurredAt: validated.OccurredAt,
			})
			return
		}
	}
	ev, err := h.store.Record(r.Context(), in)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, acceptedResponse{ID: ev.ID, OccurredAt: ev.OccurredAt})
}

func newEventID() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.NewString()
}

func (h *httpHandler) identifyVisitor(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	if v.UserID == "" {
		replyError(w, http.StatusUnauthorized, CodeUnauthenticated, "sign in first")
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r, MaxIdentifyBodyBytes, "identify body exceeds its bound")
	if !ok {
		return
	}
	var req identifyRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	if _, err := ValidateVisitorToken(req.AnonymousID); err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	if _, err := h.store.Identify(r.Context(), v.Scope, v.UserID, req.AnonymousID); err != nil {
		h.fail(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNoContent)
}

func requireJSON(w http.ResponseWriter, r *http.Request) bool {
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		replyError(w, http.StatusUnsupportedMediaType, CodeUnsupported, "send application/json")
		return false
	}
	return true
}

func (h *httpHandler) readBody(w http.ResponseWriter, r *http.Request, limit int64, tooLargeMsg string) ([]byte, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		replyError(w, http.StatusRequestEntityTooLarge, CodeTooLarge, tooLargeMsg)
		return nil, false
	} else if err != nil {
		h.internal(w, r, "read body", err)
		return nil, false
	}
	return raw, true
}

func decodeStrictJSON(w http.ResponseWriter, raw []byte, dst any) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil || dec.Decode(&struct{}{}) != io.EOF {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON request body")
		return false
	}
	return true
}

func (h *httpHandler) eventSchemaForScope(ctx context.Context, scope string) (*Schema, error) {
	if h.schemaReg != nil {
		return h.schemaReg.ForScope(ctx, scope)
	}
	if h.schema != nil {
		return h.schema, nil
	}
	return DefaultSchema(), nil
}

func (h *httpHandler) fail(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, ErrForbidden) {
		replyError(w, http.StatusForbidden, CodeForbidden, err.Error())
		return
	}
	if errors.Is(err, ErrInvalid) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	h.internal(w, r, "behavior", err)
}

func (h *httpHandler) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.log.ErrorContext(r.Context(), "behavior request failed", "op", op, "method", r.Method, "path", r.URL.Path, "error", err)
	replyError(w, http.StatusInternalServerError, CodeInternal, "behavior request failed")
}

func replyError(w http.ResponseWriter, status int, code, message string) {
	type errBody struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	writeJSON(w, status, struct {
		Error errBody `json:"error"`
	}{errBody{Code: code, Message: message}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
