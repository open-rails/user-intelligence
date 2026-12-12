package polls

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

// Viewer is who a polls HTTP request belongs to, as determined by the host.
// UserID is optional for anonymous visitors who identify with anonymous_id.
type Viewer struct {
	Scope  string
	UserID string
}

// Identify resolves the tenant scope and optional signed-in user ID for a
// request. Return an error wrapping ErrUnauthenticated to reject the request
// with 401; any other non-nil error answers 500.
type Identify func(r *http.Request) (Viewer, error)

// Store is the persistence subset used by the polls HTTP handler.
// *postgres.Store implements Store.
type Store interface {
	ListQuestions(ctx context.Context, opts ListQuestionsOptions) (QuestionPage, error)
	GetQuestion(ctx context.Context, scope, questionID string, viewer ViewerRef) (Question, error)
	Vote(ctx context.Context, in VoteInput) (Question, error)
}

// HeaderAnonymousID is the preferred HTTP header for anonymous visitor tokens on
// poll read and vote requests (avoiding URL query-string logging).
const HeaderAnonymousID = "X-Anonymous-Id"

// MaxVoteBodyBytes bounds POST /questions/{id}/vote request bodies.
const MaxVoteBodyBytes = 8 << 10

// Error codes on the wire: {"error":{"code":…,"message":…}}.
const (
	CodeUnauthenticated = "unauthenticated"
	CodeForbidden       = "forbidden"
	CodeNotFound        = "not_found"
	CodeInvalidRequest  = "invalid_request"
	CodeInvalidOption   = "invalid_option"
	CodeTooManyChoices  = "too_many_choices"
	CodePollClosed      = "poll_closed"
	CodeAlreadyVoted    = "already_voted"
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

// WithNow overrides the clock used by Handler (for testing scheduled/draft polls).
func WithNow(now func() time.Time) HandlerOption {
	return func(h *httpHandler) {
		if now != nil {
			h.now = now
		}
	}
}

// Handler serves the customer poll routes relative to where the host mounts it
// (http.StripPrefix):
//
//	GET  /questions            list active live questions (optional language, subject_*, visitor_id)
//	GET  /questions/{id}       one question with counts and viewer_choices (optional visitor_id)
//	POST /questions/{id}/vote  submit single or multi-select vote (returns updated Question, 200 OK)
func Handler(store Store, identify Identify, opts ...HandlerOption) http.Handler {
	if store == nil {
		panic("polls: Handler needs a Store")
	}
	if identify == nil {
		panic("polls: Handler needs an Identify function")
	}
	h := &httpHandler{store: store, identify: identify, log: slog.Default(), now: time.Now}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /questions", h.listQuestions)
	mux.HandleFunc("GET /questions/{id}", h.getQuestion)
	mux.HandleFunc("POST /questions/{id}/vote", h.vote)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
	return mux
}

type httpHandler struct {
	store    Store
	identify Identify
	log      *slog.Logger
	now      func() time.Time
}

type voteRequest struct {
	OptionIDs   []string `json:"option_ids"`
	OptionID    string   `json:"option_id"`
	AnonymousID string   `json:"anonymous_id"`
}

func (h *httpHandler) resolveViewer(w http.ResponseWriter, r *http.Request) (Viewer, bool) {
	v, err := h.identify(r)
	switch {
	case errors.Is(err, ErrUnauthenticated):
		replyError(w, http.StatusUnauthorized, CodeUnauthenticated, "sign in first")
		return v, false
	case errors.Is(err, ErrForbidden):
		replyError(w, http.StatusForbidden, CodeForbidden, "operator access required")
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

func anonymousIDFromRequest(r *http.Request) string {
	if tok := strings.TrimSpace(r.Header.Get(HeaderAnonymousID)); tok != "" {
		return tok
	}
	return strings.TrimSpace(r.URL.Query().Get("anonymous_id"))
}

func viewerRefFromRequest(v Viewer, anonymousParam string) ViewerRef {
	if v.UserID != "" {
		return ViewerRef{UserID: v.UserID}
	}
	if tok := strings.TrimSpace(anonymousParam); tok != "" {
		return ViewerRef{AnonymousID: tok}
	}
	return ViewerRef{}
}

func (h *httpHandler) listQuestions(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	var subj *Subject
	subSys := strings.TrimSpace(q.Get("subject_system"))
	subType := strings.TrimSpace(q.Get("subject_type"))
	subID := strings.TrimSpace(q.Get("subject_id"))
	if subSys != "" || subType != "" || subID != "" {
		if subSys == "" || subType == "" || subID == "" {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "subject_system, subject_type, and subject_id must be provided together")
			return
		}
		subj = &Subject{System: subSys, Type: subType, ID: subID}
	}
	var limit int
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > MaxListLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-100")
			return
		}
		limit = n
	}
	var includeClosed bool
	if raw := strings.TrimSpace(q.Get("include_closed")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "include_closed must be true or false")
			return
		}
		includeClosed = v
	}
	_, _, month, err := ParseMonth(q.Get("month"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "month must be YYYY-MM")
		return
	}

	page, err := h.store.ListQuestions(r.Context(), ListQuestionsOptions{
		Scope:         v.Scope,
		Language:      q.Get("language"),
		Subject:       subj,
		Viewer:        viewerRefFromRequest(v, anonymousIDFromRequest(r)),
		IncludeClosed: includeClosed,
		Month:         month,
		Limit:         limit,
		Cursor:        strings.TrimSpace(q.Get("cursor")),
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if page.Items == nil {
		page.Items = []Question{}
	}
	writeJSON(w, http.StatusOK, page)
}

func (h *httpHandler) getQuestion(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	q, err := h.store.GetQuestion(r.Context(), v.Scope, id, viewerRefFromRequest(v, anonymousIDFromRequest(r)))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	now := h.now().UTC()
	// Hide unpublished drafts (!IsActive && ClosesAt == nil) and future-scheduled
	// polls (LiveAt > now) from customer GET /questions/{id}, while still
	// allowing closed polls (ClosesAt != nil) to show final results.
	if (!q.IsActive && q.ClosesAt == nil) || q.LiveAt.After(now) {
		replyError(w, http.StatusNotFound, CodeNotFound, ErrNotFound.Error())
		return
	}
	writeJSON(w, http.StatusOK, q)
}

func (h *httpHandler) vote(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r, MaxVoteBodyBytes, "vote body exceeds its bound")
	if !ok {
		return
	}
	var req voteRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}

	singleID := strings.TrimSpace(req.OptionID)
	if singleID != "" && len(req.OptionIDs) > 0 {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "specify option_ids or option_id, not both")
		return
	}
	optionIDs := req.OptionIDs
	if len(optionIDs) == 0 && singleID != "" {
		optionIDs = []string{singleID}
	}
	if len(optionIDs) == 0 {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "option_ids must be non-empty")
		return
	}

	in := VoteInput{
		Scope:      v.Scope,
		QuestionID: r.PathValue("id"),
		OptionIDs:  optionIDs,
	}
	if v.UserID != "" {
		in.UserID = v.UserID
	} else {
		anonID := strings.TrimSpace(req.AnonymousID)
		if anonID == "" {
			anonID = strings.TrimSpace(r.Header.Get(HeaderAnonymousID))
		}
		if anonID == "" {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "vote requires authenticated user or anonymous_id")
			return
		}
		in.AnonymousID = anonID
	}

	q, err := h.store.Vote(r.Context(), in)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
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
	switch {
	case errors.Is(err, ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	case errors.Is(err, ErrPollClosed):
		replyError(w, http.StatusConflict, CodePollClosed, err.Error())
	case errors.Is(err, ErrAlreadyVoted):
		replyError(w, http.StatusConflict, CodeAlreadyVoted, err.Error())
	case errors.Is(err, ErrTooManyChoices):
		replyError(w, http.StatusBadRequest, CodeTooManyChoices, err.Error())
	case errors.Is(err, ErrInvalidOption):
		replyError(w, http.StatusBadRequest, CodeInvalidOption, err.Error())
	case errors.Is(err, ErrInvalid):
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	default:
		h.internal(w, r, "polls", err)
	}
}

func (h *httpHandler) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.log.ErrorContext(r.Context(), "polls request failed", "op", op, "method", r.Method, "path", r.URL.Path, "error", err)
	replyError(w, http.StatusInternalServerError, CodeInternal, "polls request failed")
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
