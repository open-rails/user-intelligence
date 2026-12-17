package polls

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"
)

// AdminStore is the persistence subset used by AdminHandler.
// *postgres.Store implements AdminStore, QuestionPublisher, AppScopedCloser,
// and DraftDeleter.
type AdminStore interface {
	Store
	CreateQuestion(ctx context.Context, in CreateQuestionInput) (Question, error)
	CloseQuestion(ctx context.Context, scope, questionID string) (Question, error)
}

// QuestionPublisher optionally extends AdminStore to publish draft polls
// (POST /questions/{id}/publish). *postgres.Store implements QuestionPublisher.
type QuestionPublisher interface {
	PublishQuestion(ctx context.Context, scope, appID, questionID string) (Question, error)
}

// AppScopedCloser optionally extends AdminStore so AdminHandler enforces
// per-site AppID isolation on POST /questions/{id}/close. *postgres.Store
// implements AppScopedCloser.
type AppScopedCloser interface {
	CloseQuestionForApp(ctx context.Context, scope, appID, questionID string) (Question, error)
}

// DraftDeleter optionally extends AdminStore to soft-delete unpublished
// zero-vote draft polls (DELETE /questions/{id}). *postgres.Store implements
// DraftDeleter.
type DraftDeleter interface {
	DeleteDraftQuestion(ctx context.Context, scope, appID, questionID string) error
}

// MaxCreateQuestionBodyBytes bounds POST /questions request bodies.
const MaxCreateQuestionBodyBytes = 64 << 10

// AdminHandler serves the operator poll management routes relative to where the
// host mounts it (http.StripPrefix):
//
//	GET    /questions              list questions (optional include_closed, include_inactive, language, month, subject_*, limit, cursor)
//	POST   /questions              create a poll question with 2-20 options (201 Created)
//	GET    /questions/{id}         load any question including drafts/scheduled/closed
//	POST   /questions/{id}/publish publish an unpublished draft question (200 OK)
//	POST   /questions/{id}/close   close a question immediately (200 OK)
//	DELETE /questions/{id}         soft-delete an unpublished zero-vote draft (204 No Content)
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
			store:          store,
			identify:       identify,
			log:            slog.Default(),
			now:            time.Now,
			anonCookieName: DefaultAnonymousCookieName,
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
	mux.HandleFunc("POST /questions/{id}/publish", h.publishQuestion)
	mux.HandleFunc("POST /questions/{id}/close", h.closeQuestion)
	mux.HandleFunc("DELETE /questions/{id}", h.deleteDraftQuestion)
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
	h.serveListQuestions(w, r, true)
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
	in.AppID = v.AppID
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
	q, err := h.adminStore.GetQuestion(r.Context(), v.Scope, r.PathValue("id"), ViewerRef{AppID: v.AppID})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

func (h *adminHTTPHandler) publishQuestion(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	pub, ok := h.adminStore.(QuestionPublisher)
	if !ok {
		replyError(w, http.StatusNotImplemented, CodeNotImplemented, "poll publishing is not supported by this store")
		return
	}
	q, err := pub.PublishQuestion(r.Context(), v.Scope, v.AppID, r.PathValue("id"))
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
	var (
		q   Question
		err error
	)
	if v.AppID != "" {
		closer, ok := h.adminStore.(AppScopedCloser)
		if !ok {
			h.internal(w, r, "close_question", errors.New("polls: admin store does not support app-scoped close"))
			return
		}
		q, err = closer.CloseQuestionForApp(r.Context(), v.Scope, v.AppID, r.PathValue("id"))
	} else {
		q, err = h.adminStore.CloseQuestion(r.Context(), v.Scope, r.PathValue("id"))
	}
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

func (h *adminHTTPHandler) deleteDraftQuestion(w http.ResponseWriter, r *http.Request) {
	v, ok := h.resolveViewer(w, r)
	if !ok {
		return
	}
	del, ok := h.adminStore.(DraftDeleter)
	if !ok {
		replyError(w, http.StatusNotImplemented, CodeNotImplemented, "draft deletion is not supported by this store")
		return
	}
	if err := del.DeleteDraftQuestion(r.Context(), v.Scope, v.AppID, r.PathValue("id")); err != nil {
		h.fail(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNoContent)
}
