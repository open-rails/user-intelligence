package polls

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// AdminStore is the persistence subset used by AdminHandler.
// *postgres.Store implements AdminStore.
type AdminStore interface {
	Store
	CreateQuestion(ctx context.Context, in CreateQuestionInput) (Question, error)
	CloseQuestion(ctx context.Context, scope, questionID string) (Question, error)
}

// MaxCreateQuestionBodyBytes bounds POST /questions request bodies.
const MaxCreateQuestionBodyBytes = 64 << 10

// AdminHandler serves the operator poll management routes relative to where the
// host mounts it (http.StripPrefix):
//
//	GET  /questions            list questions (optional include_closed, include_inactive, language, month, subject_*, limit, cursor)
//	POST /questions            create a poll question with 2-20 options (201 Created)
//	GET  /questions/{id}       load any question including drafts/scheduled/closed
//	POST /questions/{id}/close close a question immediately (200 OK)
//
// Mount behind operator/admin authentication via identify.
func AdminHandler(store AdminStore, identify Identify, opts ...HandlerOption) http.Handler {
	if store == nil {
		panic("polls: AdminHandler needs an AdminStore")
	}
	if identify == nil {
		panic("polls: AdminHandler needs an Identify function")
	}
	h := &adminHTTPHandler{
		httpHandler: httpHandler{
			store:    store,
			identify: identify,
			log:      slog.Default(),
			now:      time.Now,
		},
		adminStore: store,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&h.httpHandler)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /questions", h.listQuestions)
	mux.HandleFunc("POST /questions", h.createQuestion)
	mux.HandleFunc("GET /questions/{id}", h.getQuestion)
	mux.HandleFunc("POST /questions/{id}/close", h.closeQuestion)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
	return mux
}

type adminHTTPHandler struct {
	httpHandler
	adminStore AdminStore
}

func (h *adminHTTPHandler) listQuestions(w http.ResponseWriter, r *http.Request) {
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

	includeClosed := true
	if raw := strings.TrimSpace(q.Get("include_closed")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "include_closed must be true or false")
			return
		}
		includeClosed = b
	}
	includeInactive := true
	if raw := strings.TrimSpace(q.Get("include_inactive")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "include_inactive must be true or false")
			return
		}
		includeInactive = b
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

	_, _, month, err := ParseMonth(q.Get("month"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "month must be YYYY-MM")
		return
	}

	page, err := h.adminStore.ListQuestions(r.Context(), ListQuestionsOptions{
		Scope:           v.Scope,
		Language:        q.Get("language"),
		Subject:         subj,
		IncludeClosed:   includeClosed,
		IncludeInactive: includeInactive,
		Month:           month,
		Limit:           limit,
		Cursor:          strings.TrimSpace(q.Get("cursor")),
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

func (h *adminHTTPHandler) createQuestion(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r, MaxCreateQuestionBodyBytes, "question body exceeds its bound")
	if !ok {
		return
	}
	var in CreateQuestionInput
	if !decodeStrictJSON(w, raw, &in) {
		return
	}
	in.Scope = v.Scope
	q, err := h.adminStore.CreateQuestion(r.Context(), in)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, q)
}

func (h *adminHTTPHandler) getQuestion(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	q, err := h.adminStore.GetQuestion(r.Context(), v.Scope, r.PathValue("id"), ViewerRef{})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

func (h *adminHTTPHandler) closeQuestion(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	q, err := h.adminStore.CloseQuestion(r.Context(), v.Scope, r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}
