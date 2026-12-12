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
	"strconv"
	"strings"
	"time"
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

// MaxAdminBodyBytes bounds JSON request bodies accepted by AdminHandler.
const MaxAdminBodyBytes = 64 << 10

// Operator identifies an authorized staff/operator caller and the tenant scope
// they are permitted to inspect or manage.
type Operator struct {
	Scope string
	// ReadOnly, when true, permits read/evaluation routes (GET /summary,
	// GET /funnels, GET /funnels/{slug}, GET /funnels/{slug}/evaluate,
	// POST /funnels/evaluate) and rejects mutation routes (POST /funnels,
	// PUT /funnels/{slug}, DELETE /funnels/{slug}) with 403 Forbidden.
	ReadOnly bool
}

// IdentifyOperator authenticates and authorizes an operator journey/funnels request.
// Return an error wrapping ErrUnauthenticated (401) or ErrForbidden (403); any
// other non-nil error answers 500.
type IdentifyOperator func(*http.Request) (Operator, error)

// AdminStore is the persistence subset used by AdminHandler.
// *journey/postgres.Store implements AdminStore.
type AdminStore interface {
	ListFunnels(ctx context.Context, scope string) ([]FunnelDefinition, error)
	GetFunnel(ctx context.Context, scope, slug string) (FunnelDefinition, error)
	SaveFunnel(ctx context.Context, def FunnelDefinition) (FunnelDefinition, error)
	DeleteFunnel(ctx context.Context, scope, slug string) error
	EvaluateFunnel(ctx context.Context, p EvaluateFunnelParams) (EvaluatedFunnel, error)
	Funnel(ctx context.Context, p FunnelParams) (FunnelResult, error)
	DropoffReasons(ctx context.Context, p DropoffParams) ([]DropoffSummary, error)
	HighIntentNonBuyers(ctx context.Context, p NonBuyerParams) ([]NonBuyer, error)
}

// AdminHandlerOption configures AdminHandler.
type AdminHandlerOption func(*adminHandler)

// WithAdminLogger overrides the logger used for internal handler failures.
func WithAdminLogger(log *slog.Logger) AdminHandlerOption {
	return func(h *adminHandler) {
		if log != nil {
			h.log = log
		}
	}
}

// WithAdminNow overrides the clock used for relative lookback ranges (24h, 7d, 30d, 90d).
func WithAdminNow(now func() time.Time) AdminHandlerOption {
	return func(h *adminHandler) {
		if now != nil {
			h.now = now
		}
	}
}

// ListFunnelsResponse wraps the configured named funnels in scope.
type ListFunnelsResponse struct {
	Funnels []FunnelDefinition `json:"funnels"`
}

// SaveFunnelRequest creates or updates a named click-funnel definition.
type SaveFunnelRequest struct {
	Slug          string          `json:"slug,omitempty"`
	Name          string          `json:"name"`
	Description   string          `json:"description,omitempty"`
	WindowSeconds int             `json:"window_seconds"`
	Steps         []FunnelStepDef `json:"steps"`
}

// EvaluateFunnelRequest evaluates either a saved funnel by slug or ad-hoc inline steps.
type EvaluateFunnelRequest struct {
	Slug          string          `json:"slug,omitempty"`
	Steps         []FunnelStepDef `json:"steps,omitempty"`
	WindowSeconds int             `json:"window_seconds,omitempty"`
	Range         string          `json:"range,omitempty"`
	From          string          `json:"from,omitempty"`
	To            string          `json:"to,omitempty"`
	Grain         string          `json:"grain,omitempty"`
	Country       string          `json:"country,omitempty"`
	Source        string          `json:"source,omitempty"`
	Campaign      string          `json:"campaign,omitempty"`
	ProductKey    string          `json:"product_key,omitempty"`
	SignedIn      *bool           `json:"signed_in,omitempty"`
}

// SummaryResponse bundles the canonical buying funnel, passive drop-off
// classification, and authenticated high-intent non-buyers for a window.
type SummaryResponse struct {
	Range               string           `json:"range,omitempty"`
	From                time.Time        `json:"from"`
	To                  time.Time        `json:"to"`
	Funnel              FunnelResult     `json:"funnel"`
	DropoffReasons      []DropoffSummary `json:"dropoff_reasons"`
	HighIntentNonBuyers []NonBuyer       `json:"high_intent_non_buyers"`
}

// AdminHandler serves the operator journey and click-funnel management routes
// relative to where the host mounts it (http.StripPrefix):
//
//	GET    /summary                 canonical buying funnel, drop-off breakdown, and high-intent non-buyers
//	GET    /funnels                 list all named funnel definitions in scope
//	POST   /funnels                 create or upsert a named funnel using slug in body
//	GET    /funnels/{slug}          load one saved funnel definition by slug
//	PUT    /funnels/{slug}          upsert a named funnel keyed by {slug}
//	DELETE /funnels/{slug}          delete a saved funnel by {slug} (204 No Content)
//	GET    /funnels/{slug}/evaluate evaluate a saved funnel over a window and optional filters
//	POST   /funnels/evaluate        evaluate a saved funnel or ad-hoc inline steps
//
// Mount behind staff/operator authentication via identify; never expose to end users.
func AdminHandler(store AdminStore, identify IdentifyOperator, opts ...AdminHandlerOption) http.Handler {
	if store == nil {
		panic("journey: AdminHandler needs an AdminStore")
	}
	if identify == nil {
		panic("journey: AdminHandler needs an IdentifyOperator function")
	}
	h := &adminHandler{
		store:    store,
		identify: identify,
		log:      slog.Default(),
		now:      time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /summary", h.getSummary)
	mux.HandleFunc("GET /funnels", h.listFunnels)
	mux.HandleFunc("POST /funnels", h.createFunnel)
	mux.HandleFunc("POST /funnels/evaluate", h.evaluateFunnel)
	mux.HandleFunc("GET /funnels/{slug}", h.getFunnel)
	mux.HandleFunc("PUT /funnels/{slug}", h.saveFunnel)
	mux.HandleFunc("DELETE /funnels/{slug}", h.deleteFunnel)
	mux.HandleFunc("GET /funnels/{slug}/evaluate", h.evaluateSavedFunnel)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyAdminError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
	return mux
}

type adminHandler struct {
	store    AdminStore
	identify IdentifyOperator
	log      *slog.Logger
	now      func() time.Time
}

func (h *adminHandler) resolveOperator(w http.ResponseWriter, r *http.Request, requireWrite bool) (Operator, bool) {
	op, err := h.identify(r)
	switch {
	case errors.Is(err, ErrUnauthenticated):
		replyAdminError(w, http.StatusUnauthorized, CodeUnauthenticated, "sign in first")
		return Operator{}, false
	case errors.Is(err, ErrForbidden):
		replyAdminError(w, http.StatusForbidden, CodeForbidden, "operator access required")
		return Operator{}, false
	case err != nil:
		h.internal(w, r, "identify", err)
		return Operator{}, false
	}
	scope, err := ValidateScope(op.Scope)
	if err != nil {
		h.internal(w, r, "identify", err)
		return Operator{}, false
	}
	op.Scope = scope
	if requireWrite && op.ReadOnly {
		replyAdminError(w, http.StatusForbidden, CodeForbidden, "operator write access required")
		return Operator{}, false
	}
	return op, true
}

func (h *adminHandler) listFunnels(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r, false)
	if !ok {
		return
	}
	funnels, err := h.store.ListFunnels(r.Context(), op.Scope)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if funnels == nil {
		funnels = []FunnelDefinition{}
	}
	writeAdminJSON(w, http.StatusOK, ListFunnelsResponse{Funnels: funnels})
}

func (h *adminHandler) getFunnel(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r, false)
	if !ok {
		return
	}
	def, err := h.store.GetFunnel(r.Context(), op.Scope, r.PathValue("slug"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeAdminJSON(w, http.StatusOK, def)
}

func (h *adminHandler) createFunnel(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r, true)
	if !ok {
		return
	}
	if !requireAdminJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r)
	if !ok {
		return
	}
	var req SaveFunnelRequest
	if !decodeStrictAdminJSON(w, raw, &req) {
		return
	}
	saved, err := h.store.SaveFunnel(r.Context(), FunnelDefinition{
		Scope:         op.Scope,
		Slug:          req.Slug,
		Name:          req.Name,
		Description:   req.Description,
		WindowSeconds: req.WindowSeconds,
		Steps:         req.Steps,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeAdminJSON(w, http.StatusOK, saved)
}

func (h *adminHandler) saveFunnel(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r, true)
	if !ok {
		return
	}
	if !requireAdminJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r)
	if !ok {
		return
	}
	var req SaveFunnelRequest
	if !decodeStrictAdminJSON(w, raw, &req) {
		return
	}
	saved, err := h.store.SaveFunnel(r.Context(), FunnelDefinition{
		Scope:         op.Scope,
		Slug:          r.PathValue("slug"),
		Name:          req.Name,
		Description:   req.Description,
		WindowSeconds: req.WindowSeconds,
		Steps:         req.Steps,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeAdminJSON(w, http.StatusOK, saved)
}

func (h *adminHandler) deleteFunnel(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r, true)
	if !ok {
		return
	}
	if err := h.store.DeleteFunnel(r.Context(), op.Scope, r.PathValue("slug")); err != nil {
		h.fail(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNoContent)
}

func (h *adminHandler) evaluateSavedFunnel(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r, false)
	if !ok {
		return
	}
	q := r.URL.Query()
	from, to, _, err := parseAdminWindow(h.now().UTC(), q.Get("range"), q.Get("from"), q.Get("to"))
	if err != nil {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	signedIn, err := parseAdminOptionalBool(q.Get("signed_in"))
	if err != nil {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	windowSec, err := parseAdminOptionalInt("window_seconds", q.Get("window_seconds"))
	if err != nil {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	evaluated, err := h.store.EvaluateFunnel(r.Context(), EvaluateFunnelParams{
		Scope:         op.Scope,
		Slug:          r.PathValue("slug"),
		WindowSeconds: windowSec,
		From:          from,
		To:            to,
		Grain:         q.Get("grain"),
		Country:       q.Get("country"),
		Source:        q.Get("source"),
		Campaign:      q.Get("campaign"),
		ProductKey:    q.Get("product_key"),
		SignedIn:      signedIn,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if evaluated.Steps == nil {
		evaluated.Steps = []EvaluatedStep{}
	}
	writeAdminJSON(w, http.StatusOK, evaluated)
}

func (h *adminHandler) evaluateFunnel(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r, false)
	if !ok {
		return
	}
	if !requireAdminJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r)
	if !ok {
		return
	}
	var req EvaluateFunnelRequest
	if !decodeStrictAdminJSON(w, raw, &req) {
		return
	}
	from, to, _, err := parseAdminWindow(h.now().UTC(), req.Range, req.From, req.To)
	if err != nil {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	evaluated, err := h.store.EvaluateFunnel(r.Context(), EvaluateFunnelParams{
		Scope:         op.Scope,
		Slug:          req.Slug,
		Steps:         req.Steps,
		WindowSeconds: req.WindowSeconds,
		From:          from,
		To:            to,
		Grain:         req.Grain,
		Country:       req.Country,
		Source:        req.Source,
		Campaign:      req.Campaign,
		ProductKey:    req.ProductKey,
		SignedIn:      req.SignedIn,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if evaluated.Steps == nil {
		evaluated.Steps = []EvaluatedStep{}
	}
	writeAdminJSON(w, http.StatusOK, evaluated)
}

func (h *adminHandler) getSummary(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r, false)
	if !ok {
		return
	}
	q := r.URL.Query()
	from, to, rangeName, err := parseAdminWindow(h.now().UTC(), q.Get("range"), q.Get("from"), q.Get("to"))
	if err != nil {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	signedIn, err := parseAdminOptionalBool(q.Get("signed_in"))
	if err != nil {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	minIntent, err := parseAdminOptionalInt("min_intent_events", q.Get("min_intent_events"))
	if err != nil {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	if minIntent < 0 {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, "min_intent_events must be non-negative")
		return
	}
	limit, err := parseAdminOptionalInt("limit", q.Get("limit"))
	if err != nil {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	if limit < 0 || limit > 500 {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-500")
		return
	}

	ctx := r.Context()
	country := q.Get("country")
	source := q.Get("source")
	campaign := q.Get("campaign")
	productKey := q.Get("product_key")

	funnel, err := h.store.Funnel(ctx, FunnelParams{
		Scope:      op.Scope,
		From:       from,
		To:         to,
		Grain:      q.Get("grain"),
		Country:    country,
		Source:     source,
		Campaign:   campaign,
		ProductKey: productKey,
		SignedIn:   signedIn,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if funnel.Steps == nil {
		funnel.Steps = []FunnelStep{}
	}

	dropoffs, err := h.store.DropoffReasons(ctx, DropoffParams{
		Scope:      op.Scope,
		From:       from,
		To:         to,
		Country:    country,
		Source:     source,
		ProductKey: productKey,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if dropoffs == nil {
		dropoffs = []DropoffSummary{}
	}

	nonBuyers, err := h.store.HighIntentNonBuyers(ctx, NonBuyerParams{
		Scope:           op.Scope,
		Since:           from,
		Until:           to,
		MinIntentEvents: minIntent,
		Limit:           limit,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if nonBuyers == nil {
		nonBuyers = []NonBuyer{}
	}

	writeAdminJSON(w, http.StatusOK, SummaryResponse{
		Range:               rangeName,
		From:                from,
		To:                  to,
		Funnel:              funnel,
		DropoffReasons:      dropoffs,
		HighIntentNonBuyers: nonBuyers,
	})
}

func parseAdminWindow(now time.Time, rangeRaw, fromRaw, toRaw string) (time.Time, time.Time, string, error) {
	fromRaw = strings.TrimSpace(fromRaw)
	toRaw = strings.TrimSpace(toRaw)
	rangeRaw = strings.ToLower(strings.TrimSpace(rangeRaw))

	if rangeRaw != "" && (fromRaw != "" || toRaw != "") {
		return time.Time{}, time.Time{}, "", errors.New("range cannot be combined with from or to")
	}

	if fromRaw != "" || toRaw != "" {
		var from, to time.Time
		var err error
		if fromRaw != "" {
			if from, err = time.Parse(time.RFC3339Nano, fromRaw); err != nil {
				return time.Time{}, time.Time{}, "", errors.New("from must be an RFC3339 timestamp")
			}
			from = from.UTC()
		}
		if toRaw != "" {
			if to, err = time.Parse(time.RFC3339Nano, toRaw); err != nil {
				return time.Time{}, time.Time{}, "", errors.New("to must be an RFC3339 timestamp")
			}
			to = to.UTC()
		} else {
			to = now
		}
		if !from.IsZero() {
			if !from.Before(to) {
				return time.Time{}, time.Time{}, "", errors.New("from must precede to")
			}
			if to.Sub(from) > MaxFunnelRange {
				return time.Time{}, time.Time{}, "", errors.New("funnel range must not exceed 366 days")
			}
		}
		return from, to, "", nil
	}

	if rangeRaw == "" {
		rangeRaw = "7d"
	}
	var dur time.Duration
	switch rangeRaw {
	case "24h":
		dur = 24 * time.Hour
	case "7d":
		dur = 7 * 24 * time.Hour
	case "30d":
		dur = 30 * 24 * time.Hour
	case "90d":
		dur = 90 * 24 * time.Hour
	default:
		return time.Time{}, time.Time{}, "", errors.New("range must be one of 24h, 7d, 30d, 90d")
	}
	return now.Add(-dur), now, rangeRaw, nil
}

func parseAdminOptionalBool(raw string) (*bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return nil, errors.New("signed_in must be true or false")
	}
	return &v, nil
}

func parseAdminOptionalInt(field, raw string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, errors.New(field + " must be an integer")
	}
	return v, nil
}

func requireAdminJSON(w http.ResponseWriter, r *http.Request) bool {
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		replyAdminError(w, http.StatusUnsupportedMediaType, CodeUnsupported, "send application/json")
		return false
	}
	return true
}

func (h *adminHandler) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxAdminBodyBytes))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		replyAdminError(w, http.StatusRequestEntityTooLarge, CodeTooLarge, "request body exceeds its bound")
		return nil, false
	} else if err != nil {
		h.internal(w, r, "read body", err)
		return nil, false
	}
	return raw, true
}

func decodeStrictAdminJSON(w http.ResponseWriter, raw []byte, dst any) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil || dec.Decode(&struct{}{}) != io.EOF {
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON request body")
		return false
	}
	return true
}

func (h *adminHandler) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		replyAdminError(w, http.StatusNotFound, CodeNotFound, err.Error())
	case errors.Is(err, ErrInvalid):
		replyAdminError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	default:
		h.internal(w, r, "journey", err)
	}
}

func (h *adminHandler) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.log.ErrorContext(r.Context(), "journey admin request failed", "op", op, "method", r.Method, "path", r.URL.Path, "error", err)
	replyAdminError(w, http.StatusInternalServerError, CodeInternal, "journey operation failed")
}

func replyAdminError(w http.ResponseWriter, status int, code, message string) {
	type errBody struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	writeAdminJSON(w, status, struct {
		Error errBody `json:"error"`
	}{Error: errBody{Code: code, Message: message}})
}

func writeAdminJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
