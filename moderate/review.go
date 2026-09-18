package moderate

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrNotFound is a missing, foreign-tenant or already-resolved submission.
var ErrNotFound = errors.New("moderate: submission not found")

// Item is one row of the review queue.
type Item struct {
	ID            string    `json:"id"`
	Namespace     string    `json:"namespace"`
	SubjectType   string    `json:"subject_type"`
	SubjectID     string    `json:"subject_id"`
	ItemID        string    `json:"item_id,omitempty"`
	Actor         string    `json:"actor,omitempty"`
	Text          string    `json:"text"`
	State         string    `json:"state"`
	Reason        string    `json:"reason,omitempty"`
	Model         string    `json:"model,omitempty"`
	PromptVersion string    `json:"prompt_version,omitempty"`
	Confidence    float64   `json:"confidence,omitempty"`
	HasProposal   bool      `json:"has_proposal,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

// Page is one page of the queue; Next resumes after the last item.
type Page struct {
	Items []Item `json:"items"`
	Next  string `json:"next,omitempty"`
}

// QueueQuery selects what an operator is looking at. State defaults to held,
// which is the one page the owner asked for.
type QueueQuery struct {
	Namespace string
	State     string // held (default) | approved | rejected
	Cursor    string
	Limit     int
}

// Queue pages this tenant's submissions oldest-first.
func (m *Moderator) Queue(ctx context.Context, q QueueQuery) (Page, error) {
	state := q.State
	if state == "" {
		state = "held"
	}
	switch state {
	case "held", "approved", "rejected":
	default:
		return Page{}, fmt.Errorf("moderate: unknown state %q", state)
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 25
	} else if limit > 100 {
		limit = 100
	}
	after, afterID, err := parseCursor(q.Cursor)
	if err != nil {
		return Page{}, err
	}
	args := []any{m.tenant, state, after, afterID, limit + 1}
	namespace := ""
	if q.Namespace != "" {
		args = append(args, q.Namespace)
		namespace = " AND s.namespace = $6"
	}
	rows, err := m.pool.Query(ctx, `
		SELECT s.id::text, s.namespace, s.subject_type, s.subject_id, s.item_id, s.actor, s.text,
		       s.state, s.reason, s.created_at,
		       coalesce(v.model,''), coalesce(v.prompt_version,''), coalesce(v.confidence,0),
		       p.id IS NOT NULL
		FROM `+m.t.submissions+` s
		LEFT JOIN LATERAL (
			SELECT model, prompt_version, confidence FROM `+m.t.verdicts+`
			WHERE submission_id = s.id AND reviewer = '' ORDER BY decided_at DESC, id DESC LIMIT 1
		) v ON true
		LEFT JOIN `+m.t.proposals+` p ON p.submission_id = s.id
		WHERE s.tenant_id = $1 AND s.state = $2 AND (s.created_at, s.id::text) > ($3, $4)`+namespace+`
		ORDER BY s.created_at, s.id
		LIMIT $5`, args...)
	if err != nil {
		return Page{}, err
	}
	defer rows.Close()
	page := Page{Items: []Item{}}
	for rows.Next() {
		var it Item
		if err := rows.Scan(&it.ID, &it.Namespace, &it.SubjectType, &it.SubjectID, &it.ItemID, &it.Actor,
			&it.Text, &it.State, &it.Reason, &it.CreatedAt,
			&it.Model, &it.PromptVersion, &it.Confidence, &it.HasProposal); err != nil {
			return Page{}, err
		}
		page.Items = append(page.Items, it)
	}
	if err := rows.Err(); err != nil {
		return Page{}, err
	}
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		last := page.Items[limit-1]
		page.Next = strconv.FormatInt(last.CreatedAt.UnixMicro(), 10) + ":" + last.ID
	}
	return page, nil
}

// Resolution is a human decision on a held submission.
type Resolution struct {
	Decision Decision
	Reviewer string
	Reason   string
}

// Resolve records a human decision as a new verdict row and moves the
// submission. The ledger keeps the automatic verdict beside it: the pair is
// what the next few-shot set is built from. Approving a submission that
// carries a description proposal applies it through the host's applier.
func (m *Moderator) Resolve(ctx context.Context, id string, r Resolution) (Verdict, error) {
	if r.Decision != DecisionApprove && r.Decision != DecisionReject {
		return Verdict{}, fmt.Errorf("moderate: a reviewer decides approve or reject")
	}
	if strings.TrimSpace(r.Reviewer) == "" {
		return Verdict{}, fmt.Errorf("moderate: reviewer is required")
	}
	reason := strings.TrimSpace(r.Reason)
	if r.Decision == DecisionReject && reason == "" {
		return Verdict{}, fmt.Errorf("moderate: a reject carries a reason for the author")
	}
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return Verdict{}, err
	}
	defer tx.Rollback(ctx)
	var namespace string
	err = tx.QueryRow(ctx, `
		UPDATE `+m.t.submissions+`
		SET state = $3, reason = $4, reviewer = $5, reviewed_at = now(), updated_at = now()
		WHERE id = $1 AND tenant_id = $2 AND state = 'held'
		RETURNING namespace`, id, m.tenant, state(r.Decision), reason, r.Reviewer).Scan(&namespace)
	if errors.Is(err, pgx.ErrNoRows) {
		return Verdict{}, ErrNotFound
	}
	if err != nil {
		if isInvalidUUID(err) {
			return Verdict{}, ErrNotFound
		}
		return Verdict{}, err
	}
	v := Verdict{SubmissionID: id, Decision: r.Decision, Reason: reason, Confidence: 1}
	if err := appendVerdict(ctx, tx, m.t.verdicts, v, r.Reviewer); err != nil {
		return Verdict{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Verdict{}, err
	}
	if r.Decision == DecisionApprove {
		if err := m.applyProposalFor(ctx, id); err != nil && !errors.Is(err, ErrNoProposal) {
			return v, err
		}
	}
	return v, nil
}

// Example is one human decision, shown to the model as a few-shot case.
type Example struct {
	Text     string   `json:"text"`
	Decision Decision `json:"decision"`
	Reason   string   `json:"reason,omitempty"`
	// Disagreed is true when the human decided against the automatic verdict:
	// those are the cases worth teaching.
	Disagreed bool `json:"disagreed"`
}

// FewShot returns recent human decisions for a namespace, disagreements first.
func (m *Moderator) FewShot(ctx context.Context, namespace string, limit int) ([]Example, error) {
	if limit <= 0 {
		limit = 8
	} else if limit > 50 {
		limit = 50
	}
	rows, err := m.pool.Query(ctx, `
		SELECT s.text, h.decision, h.reason, coalesce(a.decision,'') <> h.decision
		FROM `+m.t.submissions+` s
		JOIN LATERAL (
			SELECT decision, reason, decided_at FROM `+m.t.verdicts+`
			WHERE submission_id = s.id AND reviewer <> '' ORDER BY decided_at DESC, id DESC LIMIT 1
		) h ON true
		LEFT JOIN LATERAL (
			SELECT decision FROM `+m.t.verdicts+`
			WHERE submission_id = s.id AND reviewer = '' ORDER BY decided_at DESC, id DESC LIMIT 1
		) a ON true
		WHERE s.tenant_id = $1 AND s.namespace = $2
		ORDER BY (coalesce(a.decision,'') <> h.decision) DESC, h.decided_at DESC
		LIMIT $3`, m.tenant, namespace, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Example
	for rows.Next() {
		var e Example
		var decision string
		if err := rows.Scan(&e.Text, &decision, &e.Reason, &e.Disagreed); err != nil {
			return nil, err
		}
		e.Decision = Decision(decision)
		out = append(out, e)
	}
	return out, rows.Err()
}

// Verdicts returns a submission's ledger, oldest first.
func (m *Moderator) Verdicts(ctx context.Context, submissionID string) ([]Verdict, error) {
	rows, err := m.pool.Query(ctx, `
		SELECT v.decision, v.reason, v.model, v.prompt_version, v.confidence, v.reviewer
		FROM `+m.t.verdicts+` v JOIN `+m.t.submissions+` s ON s.id = v.submission_id
		WHERE v.submission_id = $1 AND s.tenant_id = $2
		ORDER BY v.decided_at, v.id`, submissionID, m.tenant)
	if err != nil {
		if isInvalidUUID(err) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	defer rows.Close()
	var out []Verdict
	for rows.Next() {
		v := Verdict{SubmissionID: submissionID}
		var decision, reviewer string
		if err := rows.Scan(&decision, &v.Reason, &v.Model, &v.PromptVersion, &v.Confidence, &reviewer); err != nil {
			return nil, err
		}
		v.Decision = Decision(decision)
		out = append(out, v)
	}
	return out, rows.Err()
}

func parseCursor(cursor string) (time.Time, string, error) {
	if cursor == "" {
		return time.Time{}, "", nil
	}
	micros, id, ok := strings.Cut(cursor, ":")
	n, err := strconv.ParseInt(micros, 10, 64)
	if !ok || err != nil || id == "" {
		return time.Time{}, "", fmt.Errorf("moderate: invalid cursor")
	}
	return time.UnixMicro(n).UTC(), id, nil
}

// isInvalidUUID keeps a malformed id a not-found instead of a 500.
func isInvalidUUID(err error) bool {
	return err != nil && strings.Contains(err.Error(), "invalid input syntax for type uuid")
}
