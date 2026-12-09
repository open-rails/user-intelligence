package inbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
)

// Notification is one item as its recipient sees it.
type Notification struct {
	ID     string          `json:"id"`
	Kind   string          `json:"kind"`
	Data   json.RawMessage `json:"data"`
	Origin Origin          `json:"origin"`
	// Severity is the producer's own label; empty when it gave none.
	Severity string `json:"severity"`
	// Status is "" for a notice, else the work item's workflow state.
	Status          notify.Status `json:"status"`
	ActionRequested bool          `json:"action_requested"`
	CreatedAt       time.Time     `json:"created_at"`
	UpdatedAt       time.Time     `json:"updated_at"`
	ReadAt          *time.Time    `json:"read_at"`
	DismissedAt     *time.Time    `json:"dismissed_at"`
	ResolvedAt      *time.Time    `json:"resolved_at"`
	// Revision changes with every change to the item; Store.Transition takes
	// it, so an action applies to the version its user saw.
	Revision int64 `json:"revision"`
}

// Origin is the producer system, scope and ID a notification came from.
type Origin struct {
	System string `json:"system"`
	Scope  string `json:"scope"`
	ID     string `json:"id"`
}

// Page is one newest-first page; NextCursor is "" at the end.
type Page struct {
	Items      []Notification `json:"items"`
	NextCursor string         `json:"next_cursor"`
	HasMore    bool           `json:"has_more"`
}

// Wire is the recipient's view of a stored item.
func Wire(n notify.Item) Notification {
	return Notification{ID: n.ID, Kind: n.Kind, Data: n.Data, Origin: Origin{System: n.Origin.System, Scope: n.Origin.Scope, ID: n.Origin.ID},
		Severity: n.Severity, Status: n.Status, ActionRequested: n.ActionRequested, CreatedAt: n.CreatedAt, UpdatedAt: n.UpdatedAt,
		ReadAt: n.ReadAt, DismissedAt: n.DismissedAt, ResolvedAt: n.ResolvedAt, Revision: n.Revision}
}

// Answer is one feedback answer as the customer who gave it sees it.
type Answer struct {
	ID        string            `json:"id"`
	Prompt    string            `json:"prompt"`
	Subject   *feedback.Subject `json:"subject"`
	Text      string            `json:"text"`
	CreatedAt time.Time         `json:"created_at"`
}

// MaxFeedbackBytes bounds a feedback request body: the longest answer
// (feedback.MaxTextLength) with every character JSON-escaped, and the rest.
const MaxFeedbackBytes = 64 << 10

// Error codes on the wire: {"error":{"code":…,"message":…}}. On the producer
// route, invalid_request and conflict are the batch's own faults, which the
// sender gives up on; it retries every other answer, such as malformed_batch
// (a body this receiver cannot decode, such as a newer sender's field),
// invalid_signature and stale_timestamp.
const (
	CodeUnauthenticated  = "unauthenticated"
	CodeForbidden        = "forbidden"
	CodeNotFound         = "not_found"
	CodeInvalidRequest   = hnotify.CodeInvalidRequest
	CodeConflict         = hnotify.CodeConflict
	CodeMalformed        = "malformed_batch"
	CodeInvalidSignature = "invalid_signature"
	CodeStaleTimestamp   = "stale_timestamp"
	CodeTooLarge         = "payload_too_large"
	CodeUnsupported      = "unsupported_media_type"
	CodeInternal         = "internal_error"
)

// Handler serves the inbox's routes relative to where the host mounts it
// (http.StripPrefix):
//
//	GET            /me/notifications                  ?limit=&cursor=&unread=&dismissed=
//	GET            /me/notifications/{id}
//	PUT | DELETE   /me/notifications/{id}/read
//	PUT | DELETE   /me/notifications/{id}/dismiss
//	POST           /me/feedback                       {prompt, subject, text}: one answer
//	POST           /notifications/{producer}          a remote producer's signed batch
//	GET | POST     /unsubscribe/{token}               marketing email's one-click unsubscribe (Config.Unsubscribe)
//	GET            /t/o/{token}.gif                   signed email open-tracking pixel (Config.Outbox with tracking)
//	GET            /t/c/{token}                       signed email CTA click redirect (Config.Outbox with tracking)
//
// The /me routes act on the signed-in user only; identify runs once per such
// request and must not be nil. The producer route authenticates by the
// producer's Standard Webhooks signature (Producer.Webhook), never identify;
// the unsubscribe route by its signed token: a POST clears the marketing flag,
// a GET shows a person the form that posts.
//
// The handler does no rate limiting, CORS or CSRF protection of its own: mount
// it behind the host's. A per-user limiter in the spirit of AuthKit's former
// inbox budgets is 120 reads, 120 read or dismiss changes, 10 feedback answers
// and 300 producer batches a minute. Any body cap in front of the producer
// route must admit webhook.MaxBatchBytes; a smaller one answers 500 and the
// sender retries.
func (in *Inbox) Handler(identify Identify) http.Handler {
	if identify == nil {
		panic("inbox: Handler needs an Identify function")
	}
	h := &handler{inbox: in, identify: identify}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /me/notifications", h.list)
	mux.HandleFunc("GET /me/notifications/{id}", h.get)
	mux.HandleFunc("PUT /me/notifications/{id}/read", h.mark(true, false))
	mux.HandleFunc("DELETE /me/notifications/{id}/read", h.mark(false, false))
	mux.HandleFunc("PUT /me/notifications/{id}/dismiss", h.mark(true, true))
	mux.HandleFunc("DELETE /me/notifications/{id}/dismiss", h.mark(false, true))
	mux.HandleFunc("POST /me/feedback", h.answer)
	mux.HandleFunc("POST /notifications/{producer}", h.publish)
	if in.unsubscribe != nil {
		mux.HandleFunc("GET /unsubscribe/{token}", h.unsubscribeForm)
		mux.HandleFunc("POST /unsubscribe/{token}", h.unsubscribe)
	}
	if in.cfg.Outbox != nil && in.cfg.Outbox.TrackingEnabled() {
		th := in.cfg.Outbox.TrackingHandler()
		mux.Handle("GET /t/o/{token}", th)
		mux.Handle("GET /t/c/{token}", th)
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
	return mux
}

// EmailAnalyticsHandler serves the operator-facing outbox email delivery and
// recovery funnel routes (GET /summary) behind the host's staff/operator
// authentication. Panics if Config.Outbox is nil or identify is nil.
func (in *Inbox) EmailAnalyticsHandler(identify outbox.IdentifyOperator, opts ...outbox.AnalyticsHandlerOption) http.Handler {
	if in.cfg.Outbox == nil {
		panic("inbox: EmailAnalyticsHandler needs Config.Outbox")
	}
	return in.cfg.Outbox.AnalyticsHandler(identify, opts...)
}

type handler struct {
	inbox    *Inbox
	identify Identify
}

// viewer answers 401 or 500 itself when it returns false.
func (h *handler) viewer(w http.ResponseWriter, r *http.Request) (Viewer, bool) {
	v, err := h.identify(r)
	switch {
	case errors.Is(err, ErrUnauthenticated):
		reply(w, http.StatusUnauthorized, CodeUnauthenticated, "sign in first")
		return v, false
	case err != nil:
		h.internal(w, r, "identify", err)
		return v, false
	case v.Scope == "":
		h.internal(w, r, "identify", errors.New("viewer has no scope"))
		return v, false
	}
	return v, true
}

// me resolves the signed-in user: the viewer's scope and canonical user ID.
// Any other credential is 401.
func (h *handler) me(w http.ResponseWriter, r *http.Request) (scope, id string, ok bool) {
	v, ok := h.viewer(w, r)
	if !ok {
		return "", "", false
	}
	if v.UserID == "" {
		reply(w, http.StatusUnauthorized, CodeUnauthenticated, "sign in first")
		return "", "", false
	}
	id, err := hnotify.CanonicalID(v.UserID)
	if err != nil {
		h.internal(w, r, "identify", err)
		return "", "", false
	}
	return v.Scope, id, true
}

// user resolves the signed-in user's inbox.
func (h *handler) user(w http.ResponseWriter, r *http.Request) (*postgres.Store, notify.Recipient, bool) {
	scope, id, ok := h.me(w, r)
	if !ok {
		return nil, notify.Recipient{}, false
	}
	store, err := h.inbox.Store(scope)
	if err != nil {
		h.internal(w, r, "store", err)
		return nil, notify.Recipient{}, false
	}
	return store, notify.User(id), true
}

func (h *handler) list(w http.ResponseWriter, r *http.Request) {
	store, me, ok := h.user(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	o := notify.ListOptions{Cursor: q.Get("cursor")}
	var err error
	if v := q.Get("limit"); v != "" {
		if o.Limit, err = strconv.Atoi(v); err != nil || o.Limit < 1 || o.Limit > 100 {
			reply(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-100")
			return
		}
	}
	for name, field := range map[string]*bool{"unread": &o.UnreadOnly, "dismissed": &o.Dismissed} {
		if v := q.Get(name); v != "" {
			if *field, err = strconv.ParseBool(v); err != nil {
				reply(w, http.StatusBadRequest, CodeInvalidRequest, name+" must be true or false")
				return
			}
		}
	}
	page, err := store.List(r.Context(), me, o)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	out := Page{Items: make([]Notification, len(page.Items)), NextCursor: page.NextCursor, HasMore: page.HasMore}
	for i, n := range page.Items {
		out.Items[i] = Wire(n)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *handler) get(w http.ResponseWriter, r *http.Request) {
	store, me, ok := h.user(w, r)
	if !ok {
		return
	}
	n, err := store.Get(r.Context(), me, r.PathValue("id"))
	h.item(w, r, n, err)
}

func (h *handler) mark(on, dismiss bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		store, me, ok := h.user(w, r)
		if !ok {
			return
		}
		change := store.SetRead
		if dismiss {
			change = store.SetDismissed
		}
		n, err := change(r.Context(), me, r.PathValue("id"), on)
		h.item(w, r, n, err)
	}
}

func (h *handler) item(w http.ResponseWriter, r *http.Request, n notify.Item, err error) {
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, Wire(n))
}

// answer records the signed-in user's answer. The subject is their claim,
// kept as context; nothing checks it.
func (h *handler) answer(w http.ResponseWriter, r *http.Request) {
	scope, me, ok := h.me(w, r)
	if !ok {
		return
	}
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		reply(w, http.StatusUnsupportedMediaType, CodeUnsupported, "send application/json")
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxFeedbackBytes))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		reply(w, http.StatusRequestEntityTooLarge, CodeTooLarge, "feedback exceeds its bound")
		return
	} else if err != nil {
		h.internal(w, r, "read feedback", err)
		return
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var in struct {
		Prompt  string            `json:"prompt"`
		Subject *feedback.Subject `json:"subject"`
		Text    string            `json:"text"`
	}
	if err = dec.Decode(&in); err != nil || dec.Decode(&struct{}{}) != io.EOF {
		reply(w, http.StatusBadRequest, CodeInvalidRequest, "body must be {\"prompt\", \"subject\", \"text\"}")
		return
	}
	notifyStore, err := h.inbox.Store(scope)
	if err != nil {
		h.internal(w, r, "store", err)
		return
	}
	store, err := h.inbox.Feedback(scope)
	if err != nil {
		h.internal(w, r, "feedback store", err)
		return
	}
	var a feedback.Answer
	err = pgx.BeginFunc(r.Context(), h.inbox.cfg.Pool, func(tx pgx.Tx) error {
		if err := notifyStore.CheckNotErasedTx(r.Context(), tx, notify.User(me)); err != nil {
			return err
		}
		var rerr error
		a, rerr = store.RecordTx(r.Context(), tx, feedback.Input{CustomerID: me, Prompt: in.Prompt, Subject: in.Subject, Text: in.Text, Producer: feedback.ProducerCustomer})
		return rerr
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, Answer{ID: a.ID, Prompt: a.Prompt, Subject: a.Subject, Text: a.Text, CreatedAt: a.CreatedAt})
}

// publish receives a remote producer's signed batch (webhook.NewPublisher).
// Only the batch's own faults answer 4xx with a code the sender gives up on;
// anything the host or the network caused answers so the sender retries. A
// redelivery is applied again and changes nothing: each notice ignores a
// sequence at or below its own.
func (h *handler) publish(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("producer")
	remote, ok := h.inbox.remotes[name]
	if !ok {
		reply(w, http.StatusForbidden, CodeForbidden, "not a remote producer")
		return
	}
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		reply(w, http.StatusUnsupportedMediaType, CodeUnsupported, "send application/json")
		return
	}
	// Headers first: an unsigned or stale request is refused before its body
	// is read.
	now := time.Now()
	if !h.signed(w, webhook.CheckHeaders(r.Header, now)) {
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, webhook.MaxBatchBytes))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) && tooLarge.Limit == webhook.MaxBatchBytes {
		reply(w, http.StatusRequestEntityTooLarge, CodeTooLarge, "batch exceeds its bound")
		return
	} else if err != nil {
		// A host body cap below the bound, or an upload that failed midway.
		h.internal(w, r, "read batch", err)
		return
	}
	if _, err := webhook.Verify(r.Header, raw, now, remote.secrets...); !h.signed(w, err) {
		return
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var in struct {
		Mutations []notify.Mutation `json:"mutations"`
	}
	err = dec.Decode(&in)
	if err == nil && dec.Decode(&struct{}{}) != io.EOF {
		err = errors.New("one JSON object expected")
	}
	if err != nil {
		// Not invalid_request: a newer sender's field must wait for this
		// receiver's upgrade, not cancel its batch.
		reply(w, http.StatusBadRequest, CodeMalformed, "body must be {\"mutations\": [...]}")
		return
	}
	if err := h.inbox.Apply(r.Context(), remote.scope, name, in.Mutations); err != nil {
		h.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// signed answers a failed signature check itself, reporting whether it passed.
func (h *handler) signed(w http.ResponseWriter, err error) bool {
	switch {
	case errors.Is(err, webhook.ErrTimestamp):
		reply(w, http.StatusUnauthorized, CodeStaleTimestamp, err.Error())
	case err != nil:
		reply(w, http.StatusUnauthorized, CodeInvalidSignature, "no valid signature")
	default:
		return true
	}
	return false
}

func (h *handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, notify.ErrNotFound):
		reply(w, http.StatusNotFound, CodeNotFound, "no such notification")
	case errors.Is(err, notify.ErrRecipientErased):
		reply(w, http.StatusForbidden, CodeForbidden, "account has been erased")
	case errors.Is(err, hnotify.ErrInvalid), errors.Is(err, feedback.ErrInvalid):
		reply(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	case errors.Is(err, hnotify.ErrConflict):
		reply(w, http.StatusConflict, CodeConflict, err.Error())
	default:
		h.internal(w, r, "inbox", err)
	}
}

func (h *handler) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.inbox.log.ErrorContext(r.Context(), "inbox request failed", "op", op, "method", r.Method, "path", r.URL.Path, "error", err)
	reply(w, http.StatusInternalServerError, CodeInternal, "the inbox failed")
}

func reply(w http.ResponseWriter, status int, code, message string) {
	type body struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	writeJSON(w, status, struct {
		Error body `json:"error"`
	}{body{code, message}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	// Producers' HTML stays as sent: escaping would inflate it six-fold.
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
