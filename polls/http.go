package polls

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/internal/httpx"
)

// Viewer is who a polls HTTP request belongs to, as determined by the host.
// UserID is optional for anonymous visitors. AppID optionally isolates polls
// to one site/application within Scope. AnonymousID optionally supplies a
// server-derived anonymous voter token (ignoring client-supplied anonymous_id).
type Viewer struct {
	Scope       string
	AppID       string
	UserID      string
	AnonymousID string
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
	CodeNotDraft        = "not_draft"
	CodeNotClosed       = "not_closed"
	CodeNotImplemented  = "not_implemented"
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

// WithAnonymousCookieSecret enables HMAC-SHA256 signed HttpOnly anonymous voter
// cookies (default name "or_poll_vid", 1-year Max-Age, SameSite=Lax, Path=/).
// When non-empty, secret must be at least MinAnonymousCookieSecretBytes (16)
// bytes. Leaving secret empty is a no-op.
//
// Enabling signed cookies automatically ignores raw client-supplied
// anonymous_id values unless WithTrustClientAnonymousID(true) is also set.
func WithAnonymousCookieSecret(secret []byte) HandlerOption {
	if len(secret) > 0 && len(secret) < MinAnonymousCookieSecretBytes {
		panic("polls: WithAnonymousCookieSecret requires at least 16 bytes")
	}
	cp := bytes.Clone(secret)
	return func(h *httpHandler) {
		if len(cp) > 0 {
			h.anonCookieSecret = cp
		}
	}
}

// WithAnonymousCookieName overrides the cookie name used for signed anonymous
// voter tokens (default DefaultAnonymousCookieName, "or_poll_vid").
func WithAnonymousCookieName(name string) HandlerOption {
	name = strings.TrimSpace(name)
	return func(h *httpHandler) {
		if validCookieName(name) {
			h.anonCookieName = name
		}
	}
}

// WithAnonymousCookieSecure forces the Secure attribute on issued anonymous
// voter cookies. When omitted, Secure is set automatically on HTTPS requests
// (r.TLS != nil or X-Forwarded-Proto: https).
func WithAnonymousCookieSecure(secure bool) HandlerOption {
	return func(h *httpHandler) {
		h.anonCookieSecure = Bool(secure)
	}
}

// WithTrustClientAnonymousID controls whether raw client-supplied anonymous_id
// values (JSON body, X-Anonymous-Id header, or query param) are accepted for
// anonymous guests. By default, client-supplied anonymous IDs are ignored
// whenever WithAnonymousCookieSecret, WithVoteClientIP, or
// WithAnonymousIPFallback(true) is configured, and accepted otherwise for
// backwards compatibility.
func WithTrustClientAnonymousID(trust bool) HandlerOption {
	return func(h *httpHandler) {
		h.trustClientAnon = Bool(trust)
	}
}

// WithAnonymousIPFallback enables or disables deterministic HMAC/SHA-256 IP
// fallback identity for cookieless anonymous votes (blocking stateless scripts
// that drop cookies from stuffing votes from one IP). Raw IPs are never stored.
// Enabled automatically when WithVoteClientIP is configured.
func WithAnonymousIPFallback(enabled bool) HandlerOption {
	return func(h *httpHandler) {
		h.anonIPFallback = Bool(enabled)
	}
}

// WithVoteClientIP configures the trusted client IP extractor used for
// cookieless anonymous vote fallback. Setting this option automatically enables
// anonymous IP fallback and disables trusting raw client-supplied anonymous_id
// values unless overridden explicitly.
func WithVoteClientIP(fn func(*http.Request) string) HandlerOption {
	return func(h *httpHandler) {
		if fn != nil {
			h.voteClientIP = fn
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
	h := &httpHandler{
		store:          store,
		identify:       identify,
		log:            slog.Default(),
		now:            time.Now,
		anonCookieName: DefaultAnonymousCookieName,
	}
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
	store            Store
	identify         Identify
	log              *slog.Logger
	now              func() time.Time
	anonCookieSecret []byte
	anonCookieName   string
	anonCookieSecure *bool
	trustClientAnon  *bool
	anonIPFallback   *bool
	voteClientIP     func(*http.Request) string
}

type voteRequest struct {
	OptionIDs   []string `json:"option_ids"`
	OptionID    string   `json:"option_id"`
	AnonymousID string   `json:"anonymous_id"`
}

func (h *httpHandler) resolveViewer(w http.ResponseWriter, r *http.Request) (Viewer, bool) {
	v, err := h.identify(r)
	if !httpx.HandleAuthError(w, err, ErrUnauthenticated, ErrForbidden, func(op string, e error) { h.internal(w, r, op, e) }) {
		return v, false
	}
	if strings.TrimSpace(v.Scope) == "" {
		h.internal(w, r, "identify", errors.New("viewer has no scope"))
		return v, false
	}
	if appID, err := ValidateAppID(v.AppID); err != nil {
		h.internal(w, r, "identify", err)
		return v, false
	} else {
		v.AppID = appID
	}
	if v.UserID != "" {
		id, err := ValidateUserID(v.UserID)
		if err != nil {
			h.internal(w, r, "identify", err)
			return v, false
		}
		v.UserID = id
	}
	if strings.TrimSpace(v.AnonymousID) != "" {
		tok, err := ValidateVisitorToken(v.AnonymousID)
		if err != nil {
			h.internal(w, r, "identify", err)
			return v, false
		}
		v.AnonymousID = tok
	}
	return v, true
}

func (h *httpHandler) anonIPFallbackEnabled() bool {
	if h.anonIPFallback != nil {
		return *h.anonIPFallback
	}
	return h.voteClientIP != nil
}

func (h *httpHandler) trustClientAnonEnabled() bool {
	if h.trustClientAnon != nil {
		return *h.trustClientAnon
	}
	return len(h.anonCookieSecret) == 0 && !h.anonIPFallbackEnabled()
}

func (h *httpHandler) deriveRequestIPVisitorID(r *http.Request, scope, appID string) string {
	var rawIP string
	if h.voteClientIP != nil {
		rawIP = h.voteClientIP(r)
	} else {
		rawIP = remoteAddrIP(r.RemoteAddr)
	}
	return deriveIPVisitorID(h.anonCookieSecret, scope, appID, rawIP)
}

func anonymousIDFromRequest(r *http.Request) string {
	if tok := strings.TrimSpace(r.Header.Get(HeaderAnonymousID)); tok != "" {
		return tok
	}
	return strings.TrimSpace(r.URL.Query().Get("anonymous_id"))
}

func (h *httpHandler) viewerRefForRead(w http.ResponseWriter, r *http.Request, v Viewer) ViewerRef {
	ref := ViewerRef{AppID: v.AppID}
	if v.UserID != "" {
		ref.UserID = v.UserID
		return ref
	}
	if v.AnonymousID != "" {
		ref.AnonymousID = v.AnonymousID
		return ref
	}
	if len(h.anonCookieSecret) > 0 {
		if vid, ok := readAnonymousCookie(r, h.anonCookieName, v.Scope, v.AppID, h.anonCookieSecret); ok {
			ref.AnonymousID = vid
			return ref
		}
		if vid, err := mintRandomVisitorID(); err == nil {
			writeAnonymousCookie(w, r, h.anonCookieName, v.Scope, v.AppID, vid, h.anonCookieSecret, h.anonCookieSecure)
		}
		if h.trustClientAnonEnabled() {
			ref.AnonymousID = anonymousIDFromRequest(r)
		}
		return ref
	}
	if h.anonIPFallbackEnabled() && !h.trustClientAnonEnabled() {
		if ipVid := h.deriveRequestIPVisitorID(r, v.Scope, v.AppID); ipVid != "" {
			ref.AnonymousID = ipVid
		}
		return ref
	}
	if h.trustClientAnonEnabled() {
		ref.AnonymousID = anonymousIDFromRequest(r)
	}
	return ref
}

func (h *httpHandler) resolveAnonymousForVote(w http.ResponseWriter, r *http.Request, v Viewer, bodyAnonID string) (string, bool) {
	if v.AnonymousID != "" {
		return v.AnonymousID, true
	}
	if len(h.anonCookieSecret) > 0 {
		if vid, ok := readAnonymousCookie(r, h.anonCookieName, v.Scope, v.AppID, h.anonCookieSecret); ok {
			return vid, true
		}
		if h.anonIPFallbackEnabled() {
			if ipVid := h.deriveRequestIPVisitorID(r, v.Scope, v.AppID); ipVid != "" {
				writeAnonymousCookie(w, r, h.anonCookieName, v.Scope, v.AppID, ipVid, h.anonCookieSecret, h.anonCookieSecure)
				return ipVid, true
			}
		}
		vid, err := mintRandomVisitorID()
		if err != nil {
			h.internal(w, r, "mint_anonymous_cookie", err)
			return "", false
		}
		writeAnonymousCookie(w, r, h.anonCookieName, v.Scope, v.AppID, vid, h.anonCookieSecret, h.anonCookieSecure)
		return vid, true
	}
	if h.anonIPFallbackEnabled() {
		if ipVid := h.deriveRequestIPVisitorID(r, v.Scope, v.AppID); ipVid != "" {
			return ipVid, true
		}
	}
	if h.trustClientAnonEnabled() {
		anonID := strings.TrimSpace(bodyAnonID)
		if anonID == "" {
			anonID = strings.TrimSpace(r.Header.Get(HeaderAnonymousID))
		}
		if anonID == "" {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "vote requires authenticated user or anonymous_id")
			return "", false
		}
		return anonID, true
	}
	replyError(w, http.StatusBadRequest, CodeInvalidRequest, "vote requires authenticated user or verified anonymous session")
	return "", false
}

func (h *httpHandler) listQuestions(w http.ResponseWriter, r *http.Request) {
	h.serveListQuestions(w, r, false)
}

func (h *httpHandler) serveListQuestions(w http.ResponseWriter, r *http.Request, admin bool) {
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
	limit, err := httpx.ParseOptionalBoundedInt("limit", q.Get("limit"), 1, MaxListLimit)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	includeClosed := admin
	if b, err := httpx.ParseOptionalBool("include_closed", q.Get("include_closed")); err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	} else if b != nil {
		includeClosed = *b
	}
	includeInactive := admin
	if admin {
		if b, err := httpx.ParseOptionalBool("include_inactive", q.Get("include_inactive")); err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return
		} else if b != nil {
			includeInactive = *b
		}
	}
	_, _, month, err := ParseMonth(q.Get("month"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "month must be YYYY-MM")
		return
	}

	opts := ListQuestionsOptions{
		Scope:           v.Scope,
		AppID:           v.AppID,
		Language:        q.Get("language"),
		Subject:         subj,
		IncludeClosed:   includeClosed,
		IncludeInactive: includeInactive,
		Month:           month,
		Limit:           limit,
		Cursor:          strings.TrimSpace(q.Get("cursor")),
	}
	if !admin {
		opts.Viewer = h.viewerRefForRead(w, r, v)
	}
	page, err := h.store.ListQuestions(r.Context(), opts)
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
	q, err := h.store.GetQuestion(r.Context(), v.Scope, id, h.viewerRefForRead(w, r, v))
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
		AppID:      v.AppID,
		QuestionID: r.PathValue("id"),
		OptionIDs:  optionIDs,
	}
	if v.UserID != "" {
		in.UserID = v.UserID
	} else {
		anonID, ok := h.resolveAnonymousForVote(w, r, v, req.AnonymousID)
		if !ok {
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
	return httpx.RequireJSON(w, r)
}

func (h *httpHandler) readBody(w http.ResponseWriter, r *http.Request, limit int64, tooLargeMsg string) ([]byte, bool) {
	return httpx.ReadBody(w, r, limit, tooLargeMsg, func(op string, err error) { h.internal(w, r, op, err) })
}

func decodeStrictJSON(w http.ResponseWriter, raw []byte, dst any) bool {
	return httpx.DecodeStrictJSON(w, raw, dst)
}

func (h *httpHandler) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	case errors.Is(err, ErrPollClosed):
		replyError(w, http.StatusConflict, CodePollClosed, err.Error())
	case errors.Is(err, ErrAlreadyVoted):
		replyError(w, http.StatusConflict, CodeAlreadyVoted, err.Error())
	case errors.Is(err, ErrNotDraft):
		replyError(w, http.StatusConflict, CodeNotDraft, err.Error())
	case errors.Is(err, ErrNotClosed):
		replyError(w, http.StatusConflict, CodeNotClosed, err.Error())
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
	httpx.WriteInternalError(w, r, h.log, "polls request failed", op, "polls request failed", err)
}

func replyError(w http.ResponseWriter, status int, code, message string) {
	httpx.WriteError(w, status, code, message)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	httpx.WriteJSON(w, status, v)
}
