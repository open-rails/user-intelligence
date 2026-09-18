package moderate

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrStaleRevision is what an applier returns when the subject moved on
	// since the proposal was written. The proposal is then never applied.
	ErrStaleRevision = errors.New("moderate: the proposal's base revision is no longer current")
	// ErrNoApplier is a proposal approved without a host applier configured.
	ErrNoApplier = errors.New("moderate: no ProposalApplier is configured")
	// ErrNoProposal is returned when a submission carries no proposal.
	ErrNoProposal = errors.New("moderate: submission has no proposal")
)

// AppliedProposal is what the host writes when a proposal is approved.
type AppliedProposal struct {
	Tenant      string
	SubjectType string
	SubjectID   string
	// BaseRevision is the revision the text was written against. The applier
	// MUST compare-and-set on it inside its own transaction and return
	// ErrStaleRevision when it no longer matches: only the host can make that
	// check atomic with the write.
	BaseRevision int64
	Text         string
	Actor        string
	Reviewer     string
}

// ProposalApplier writes an approved description edit into host content.
type ProposalApplier interface {
	Apply(ctx context.Context, p AppliedProposal) (revision int64, err error)
}

// ProposalInput is a proposed edit of a description.
type ProposalInput struct {
	SubjectType  string
	SubjectID    string
	Actor        string
	BaseRevision int64
	BaseText     string
	ProposedText string
}

// Proposal is a stored edit with its lifecycle.
type Proposal struct {
	ID              string    `json:"id"`
	SubmissionID    string    `json:"submission_id"`
	SubjectType     string    `json:"subject_type"`
	SubjectID       string    `json:"subject_id"`
	BaseRevision    int64     `json:"base_revision"`
	BaseText        string    `json:"base_text,omitempty"`
	ProposedText    string    `json:"proposed_text"`
	Status          string    `json:"status"`
	AppliedRevision int64     `json:"applied_revision,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

// Diff renders the proposal as a line diff for a reviewer.
func (p Proposal) Diff() []DiffLine { return diffLines(p.BaseText, p.ProposedText) }

// DiffLine is one line of a proposal's diff.
type DiffLine struct {
	Op   string `json:"op"` // " " | "-" | "+"
	Text string `json:"text"`
}

// Propose screens a description edit and records it as a diff against the
// subject revision it was written on. An approved proposal applies only while
// that revision is current.
func (m *Moderator) Propose(ctx context.Context, in ProposalInput) (Verdict, Proposal, error) {
	if strings.TrimSpace(in.ProposedText) == "" {
		return Verdict{}, Proposal{}, fmt.Errorf("moderate: proposed text is required")
	}
	if in.BaseRevision <= 0 {
		return Verdict{}, Proposal{}, fmt.Errorf("moderate: a proposal needs the base revision it was written against")
	}
	v, err := m.Screen(ctx, Input{
		Namespace:   NamespaceDescriptions,
		SubjectType: in.SubjectType,
		SubjectID:   in.SubjectID,
		Actor:       in.Actor,
		Text:        in.ProposedText,
	})
	if err != nil {
		return Verdict{}, Proposal{}, err
	}
	p := Proposal{
		SubmissionID: v.SubmissionID, SubjectType: in.SubjectType, SubjectID: in.SubjectID,
		BaseRevision: in.BaseRevision, BaseText: in.BaseText, ProposedText: in.ProposedText,
		Status: "pending",
	}
	if v.Decision == DecisionReject {
		p.Status = "rejected"
	}
	err = m.pool.QueryRow(ctx, `
		INSERT INTO `+m.t.proposals+`
			(submission_id, tenant_id, subject_type, subject_id, base_revision, base_text, proposed_text, status)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		RETURNING id::text, created_at`,
		p.SubmissionID, m.tenant, p.SubjectType, p.SubjectID, p.BaseRevision, p.BaseText, p.ProposedText, p.Status).
		Scan(&p.ID, &p.CreatedAt)
	if err != nil {
		return Verdict{}, Proposal{}, fmt.Errorf("moderate: record proposal: %w", err)
	}
	if v.Decision == DecisionApprove {
		if err := m.applyProposalFor(ctx, v.SubmissionID); err != nil {
			return v, p, err
		}
		p.Status = "applied"
	}
	return v, p, nil
}

// Proposals lists proposals by status (default pending), oldest first.
func (m *Moderator) Proposals(ctx context.Context, status string, limit int) ([]Proposal, error) {
	if status == "" {
		status = "pending"
	}
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	rows, err := m.pool.Query(ctx, `
		SELECT id::text, submission_id::text, subject_type, subject_id, base_revision, base_text,
		       proposed_text, status, coalesce(applied_revision,0), created_at
		FROM `+m.t.proposals+`
		WHERE tenant_id = $1 AND status = $2
		ORDER BY created_at, id LIMIT $3`, m.tenant, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Proposal
	for rows.Next() {
		var p Proposal
		if err := rows.Scan(&p.ID, &p.SubmissionID, &p.SubjectType, &p.SubjectID, &p.BaseRevision,
			&p.BaseText, &p.ProposedText, &p.Status, &p.AppliedRevision, &p.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// applyProposalFor hands an approved proposal to the host applier. A stale
// base revision is recorded and never applied: the edit is re-proposed against
// the new text instead of silently overwriting someone else's work.
func (m *Moderator) applyProposalFor(ctx context.Context, submissionID string) error {
	var p Proposal
	var actor, reviewer string
	err := m.pool.QueryRow(ctx, `
		SELECT p.id::text, p.subject_type, p.subject_id, p.base_revision, p.proposed_text,
		       s.actor, coalesce(s.reviewer,'')
		FROM `+m.t.proposals+` p JOIN `+m.t.submissions+` s ON s.id = p.submission_id
		WHERE p.submission_id = $1 AND p.tenant_id = $2 AND p.status = 'pending'`,
		submissionID, m.tenant).
		Scan(&p.ID, &p.SubjectType, &p.SubjectID, &p.BaseRevision, &p.ProposedText, &actor, &reviewer)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNoProposal
	}
	if err != nil {
		return err
	}
	if m.applier == nil {
		return ErrNoApplier
	}
	revision, err := m.applier.Apply(ctx, AppliedProposal{
		Tenant: m.tenant, SubjectType: p.SubjectType, SubjectID: p.SubjectID,
		BaseRevision: p.BaseRevision, Text: p.ProposedText, Actor: actor, Reviewer: reviewer,
	})
	if errors.Is(err, ErrStaleRevision) {
		if _, dberr := m.pool.Exec(ctx, `UPDATE `+m.t.proposals+`
			SET status = 'stale', updated_at = now() WHERE id = $1`, p.ID); dberr != nil {
			return dberr
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("moderate: apply proposal: %w", err)
	}
	_, err = m.pool.Exec(ctx, `UPDATE `+m.t.proposals+`
		SET status = 'applied', applied_revision = $2, applied_at = now(), updated_at = now()
		WHERE id = $1`, p.ID, revision)
	return err
}

// diffLines is a minimal LCS line diff — enough for a reviewer to see what an
// edit changes without pulling in a diff library.
func diffLines(before, after string) []DiffLine {
	a := splitLines(before)
	b := splitLines(after)
	lcs := make([][]int, len(a)+1)
	for i := range lcs {
		lcs[i] = make([]int, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	var out []DiffLine
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, DiffLine{Op: " ", Text: a[i]})
			i, j = i+1, j+1
		case lcs[i+1][j] >= lcs[i][j+1]:
			out = append(out, DiffLine{Op: "-", Text: a[i]})
			i++
		default:
			out = append(out, DiffLine{Op: "+", Text: b[j]})
			j++
		}
	}
	for ; i < len(a); i++ {
		out = append(out, DiffLine{Op: "-", Text: a[i]})
	}
	for ; j < len(b); j++ {
		out = append(out, DiffLine{Op: "+", Text: b[j]})
	}
	return out
}

func splitLines(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n")
}
