package journey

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

	hnotify "github.com/open-rails/helpers/notify"
)

// Viewer is who a browser journey request belongs to, as determined by the
// host. UserID is optional on POST /events (for anonymous visitors) and
// required on POST /identify.
type Viewer struct {
	Scope       string
	UserID      string
	Country     string
	DeviceClass DeviceClass
}

// Identify resolves the tenant scope, optional signed-in user ID, and coarse
// edge-derived Country / DeviceClass for a request. Return an error wrapping
// ErrUnauthenticated to reject the request with 401; any other non-nil error
// answers 500.
type Identify func(r *http.Request) (Viewer, error)

// Recorder is the persistence subset used by the browser HTTP handler.
// *postgres.Store implements Recorder.
type Recorder interface {
	Record(ctx context.Context, in EventInput) (Event, error)
	Identify(ctx context.Context, scope, visitorToken, userID string) (int64, error)
}

// Body limits enforced by the browser HTTP handler.
const (
	MaxEventBodyBytes    = 16 << 10
	MaxIdentifyBodyBytes = 4 << 10
)

// Error codes on the wire: {"error":{"code":…,"message":…}}.
const (
	CodeUnauthenticated = "unauthenticated"
	CodeNotFound        = "not_found"
	CodeInvalidRequest  = hnotify.CodeInvalidRequest
	CodeTooLarge        = "payload_too_large"
	CodeUnsupported     = "unsupported_media_type"
	CodeInternal        = "internal_error"
)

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

// Handler serves the browser journey routes relative to where the host mounts
// it (http.StripPrefix):
//
//	POST /events    records one of the 4 browser funnel events (202 Accepted)
//	POST /identify  stitches an anonymous visitor_id to the signed-in user (204 No Content)
//
// Server-only billing events (checkout_created, checkout_abandoned,
// checkout_paid, payment_failed) are rejected on POST /events with 400 and must
// be ingested server-side via Store.IngestBillingEvent.
func Handler(store Recorder, identify Identify, opts ...HandlerOption) http.Handler {
	if store == nil {
		panic("journey: Handler needs a Recorder store")
	}
	if identify == nil {
		panic("journey: Handler needs an Identify function")
	}
	h := &httpHandler{store: store, identify: identify, log: slog.Default()}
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
	store    Recorder
	identify Identify
	log      *slog.Logger
}

type browserEventRequest struct {
	Kind              EventKind      `json:"kind"`
	VisitorID         string         `json:"visitor_id"`
	SignedIn          *bool          `json:"signed_in"`
	Path              string         `json:"path"`
	ProductKey        string         `json:"product_key"`
	CheckoutSessionID string         `json:"checkout_session_id"`
	Attribution       Attribution    `json:"attribution"`
	Properties        map[string]any `json:"properties"`
}

type identifyRequest struct {
	VisitorID string `json:"visitor_id"`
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
	var req browserEventRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	if !req.Kind.IsBrowser() {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "kind must be one of page_viewed, cta_clicked, auth_started, auth_completed")
		return
	}
	if strings.TrimSpace(req.CheckoutSessionID) != "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "checkout_session_id is server-only")
		return
	}
	visitorID := strings.TrimSpace(req.VisitorID)
	if v.UserID == "" && visitorID == "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "event requires authenticated user or visitor_id")
		return
	}
	if visitorID != "" {
		var err error
		visitorID, err = ValidateVisitorToken(visitorID)
		if err != nil {
			h.fail(w, r, err)
			return
		}
	}
	// SignedIn is derived strictly server-side from verified authentication.
	signedIn := v.UserID != ""
	ev, err := h.store.Record(r.Context(), EventInput{
		Scope:        v.Scope,
		Kind:         req.Kind,
		UserID:       v.UserID,
		VisitorToken: visitorID,
		SignedIn:     signedIn,
		Country:      v.Country,
		DeviceClass:  v.DeviceClass,
		Path:         req.Path,
		ProductKey:   req.ProductKey,
		Attribution:  req.Attribution,
		Properties:   req.Properties,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, acceptedResponse{ID: ev.ID, OccurredAt: ev.OccurredAt})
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
	visitorID := strings.TrimSpace(req.VisitorID)
	if visitorID == "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "visitor_id is required")
		return
	}
	visitorID, err := ValidateVisitorToken(visitorID)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if _, err := h.store.Identify(r.Context(), v.Scope, visitorID, v.UserID); err != nil {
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

func (h *httpHandler) fail(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, ErrInvalid) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	h.internal(w, r, "journey", err)
}

func (h *httpHandler) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.log.ErrorContext(r.Context(), "journey request failed", "op", op, "method", r.Method, "path", r.URL.Path, "error", err)
	replyError(w, http.StatusInternalServerError, CodeInternal, "journey request failed")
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
