package intelligence

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/open-rails/user-intelligence/moderate"
)

// The operator surface is one page: the review queue, the proposals waiting on
// it, and the issues reports rolled up into. It carries no authentication of
// its own — the host mounts it behind the admin door and supplies the
// Operator port, and without that port every route refuses.
func (r *Runtime) mount() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /review", r.handleQueue)
	mux.HandleFunc("POST /review/{id}/resolve", r.handleResolve)
	mux.HandleFunc("GET /review/{id}/verdicts", r.handleVerdicts)
	mux.HandleFunc("GET /review/fewshot", r.handleFewShot)
	mux.HandleFunc("GET /proposals", r.handleProposals)
	mux.HandleFunc("GET /issues", r.handleIssues)
	mux.HandleFunc("POST /issues/{id}/close", r.handleCloseIssue)
	return mux
}

func (r *Runtime) operatorID(req *http.Request) (string, bool) {
	if r.operator == nil {
		return "", false
	}
	id, ok := r.operator.Operator(req.Context())
	return id, ok && id != ""
}

// guard fails closed: no Operator port, or no operator in context, is 401.
func (r *Runtime) guard(w http.ResponseWriter, req *http.Request) (string, *moderate.Moderator, bool) {
	id, ok := r.operatorID(req)
	if !ok {
		writeErr(w, http.StatusUnauthorized, "an operator identity is required")
		return "", nil, false
	}
	if r.moderator == nil {
		writeErr(w, http.StatusNotImplemented, "moderation is not configured")
		return "", nil, false
	}
	return id, r.moderator, true
}

func (r *Runtime) handleQueue(w http.ResponseWriter, req *http.Request) {
	_, m, ok := r.guard(w, req)
	if !ok {
		return
	}
	q := req.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	page, err := m.Queue(req.Context(), moderate.QueueQuery{
		Namespace: q.Get("namespace"), State: q.Get("state"), Cursor: q.Get("cursor"), Limit: limit,
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (r *Runtime) handleResolve(w http.ResponseWriter, req *http.Request) {
	operator, m, ok := r.guard(w, req)
	if !ok {
		return
	}
	var in struct {
		Decision string `json:"decision"`
		Reason   string `json:"reason"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1<<20)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid body")
		return
	}
	v, err := m.Resolve(req.Context(), req.PathValue("id"), moderate.Resolution{
		Decision: moderate.Decision(in.Decision), Reviewer: operator, Reason: in.Reason,
	})
	switch {
	case errors.Is(err, moderate.ErrNotFound):
		writeErr(w, http.StatusNotFound, "not found")
	case errors.Is(err, moderate.ErrNoApplier):
		writeErr(w, http.StatusNotImplemented, "no proposal applier is configured")
	case err != nil:
		writeErr(w, http.StatusBadRequest, err.Error())
	default:
		writeJSON(w, http.StatusOK, map[string]any{"decision": v.Decision, "reason": v.Reason})
	}
}

func (r *Runtime) handleVerdicts(w http.ResponseWriter, req *http.Request) {
	_, m, ok := r.guard(w, req)
	if !ok {
		return
	}
	out, err := m.Verdicts(req.Context(), req.PathValue("id"))
	if errors.Is(err, moderate.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"verdicts": out})
}

func (r *Runtime) handleFewShot(w http.ResponseWriter, req *http.Request) {
	_, m, ok := r.guard(w, req)
	if !ok {
		return
	}
	limit, _ := strconv.Atoi(req.URL.Query().Get("limit"))
	out, err := m.FewShot(req.Context(), req.URL.Query().Get("namespace"), limit)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"examples": out})
}

func (r *Runtime) handleProposals(w http.ResponseWriter, req *http.Request) {
	_, m, ok := r.guard(w, req)
	if !ok {
		return
	}
	limit, _ := strconv.Atoi(req.URL.Query().Get("limit"))
	out, err := m.Proposals(req.Context(), req.URL.Query().Get("status"), limit)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	type withDiff struct {
		moderate.Proposal
		Diff []moderate.DiffLine `json:"diff"`
	}
	items := make([]withDiff, 0, len(out))
	for _, p := range out {
		items = append(items, withDiff{Proposal: p, Diff: p.Diff()})
	}
	writeJSON(w, http.StatusOK, map[string]any{"proposals": items})
}

func (r *Runtime) handleIssues(w http.ResponseWriter, req *http.Request) {
	_, m, ok := r.guard(w, req)
	if !ok {
		return
	}
	limit, _ := strconv.Atoi(req.URL.Query().Get("limit"))
	out, err := m.Issues(req.Context(), req.URL.Query().Get("status"), limit)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"issues": out})
}

func (r *Runtime) handleCloseIssue(w http.ResponseWriter, req *http.Request) {
	operator, m, ok := r.guard(w, req)
	if !ok {
		return
	}
	err := m.CloseIssue(req.Context(), req.PathValue("id"), operator)
	switch {
	case errors.Is(err, moderate.ErrNotFound):
		writeErr(w, http.StatusNotFound, "not found")
	case err != nil:
		writeErr(w, http.StatusBadRequest, err.Error())
	default:
		writeJSON(w, http.StatusOK, map[string]string{"status": "closed"})
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
