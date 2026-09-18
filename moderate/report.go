package moderate

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// ReportInput is a user's "please fix this" about a work or the site.
type ReportInput struct {
	SubjectType string
	SubjectID   string
	Actor       string
	Text        string
	// Theme overrides the model's theme, for a host that already asked the
	// user to pick one.
	Theme string
}

// Issue is one operator queue item. Repeated reports of the same problem bump
// report_count instead of creating another row.
type Issue struct {
	ID          string    `json:"id"`
	SubjectType string    `json:"subject_type"`
	SubjectID   string    `json:"subject_id"`
	Theme       string    `json:"theme"`
	Title       string    `json:"title"`
	Status      string    `json:"status"`
	ReportCount int       `json:"report_count"`
	FirstSeenAt time.Time `json:"first_seen_at"`
	LastSeenAt  time.Time `json:"last_seen_at"`
}

const otherTheme = "other"

// Report screens a report and files it into the operator queue. A report is
// never rejected: the policy holds it for an operator, and duplicates of one
// problem collapse into one issue.
func (m *Moderator) Report(ctx context.Context, in ReportInput) (Verdict, Issue, error) {
	v, err := m.Screen(ctx, Input{
		Namespace:   NamespaceReports,
		SubjectType: in.SubjectType,
		SubjectID:   in.SubjectID,
		Actor:       in.Actor,
		Text:        in.Text,
	})
	if err != nil {
		return Verdict{}, Issue{}, err
	}
	theme := themeSlug(in.Theme)
	if theme == "" {
		theme = v.Theme
	}
	if theme == "" {
		theme = otherTheme
	}
	v.Theme = theme
	title := strings.TrimSpace(v.Reason)
	if title == "" || title == ReasonUnsure {
		title = truncate(strings.TrimSpace(in.Text), 120)
	}
	issue, err := m.fileIssue(ctx, in, theme, title, v.SubmissionID)
	if err != nil {
		return v, Issue{}, err
	}
	return v, issue, nil
}

// fileIssue upserts the open issue for (subject, theme) and links the report.
func (m *Moderator) fileIssue(ctx context.Context, in ReportInput, theme, title, submissionID string) (Issue, error) {
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return Issue{}, err
	}
	defer tx.Rollback(ctx)
	var issue Issue
	err = tx.QueryRow(ctx, `
		INSERT INTO `+m.t.issues+` (tenant_id, subject_type, subject_id, theme, title, report_count)
		VALUES ($1,$2,$3,$4,$5,0)
		ON CONFLICT (tenant_id, subject_type, subject_id, theme) WHERE status = 'open'
		DO UPDATE SET last_seen_at = now()
		RETURNING id::text, subject_type, subject_id, theme, title, status, report_count, first_seen_at, last_seen_at`,
		m.tenant, in.SubjectType, in.SubjectID, theme, title).
		Scan(&issue.ID, &issue.SubjectType, &issue.SubjectID, &issue.Theme, &issue.Title, &issue.Status,
			&issue.ReportCount, &issue.FirstSeenAt, &issue.LastSeenAt)
	if err != nil {
		return Issue{}, fmt.Errorf("moderate: file issue: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO `+m.t.issueReports+` (issue_id, submission_id) VALUES ($1,$2)
		ON CONFLICT DO NOTHING`, issue.ID, submissionID)
	if err != nil {
		return Issue{}, err
	}
	if tag.RowsAffected() == 1 {
		if err := tx.QueryRow(ctx, `
			UPDATE `+m.t.issues+` SET report_count = report_count + 1 WHERE id = $1
			RETURNING report_count`, issue.ID).Scan(&issue.ReportCount); err != nil {
			return Issue{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Issue{}, err
	}
	return issue, nil
}

// Issues lists operator issues, busiest first.
func (m *Moderator) Issues(ctx context.Context, status string, limit int) ([]Issue, error) {
	if status == "" {
		status = "open"
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := m.pool.Query(ctx, `
		SELECT id::text, subject_type, subject_id, theme, title, status, report_count, first_seen_at, last_seen_at
		FROM `+m.t.issues+`
		WHERE tenant_id = $1 AND status = $2
		ORDER BY report_count DESC, last_seen_at DESC LIMIT $3`, m.tenant, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Issue
	for rows.Next() {
		var i Issue
		if err := rows.Scan(&i.ID, &i.SubjectType, &i.SubjectID, &i.Theme, &i.Title, &i.Status,
			&i.ReportCount, &i.FirstSeenAt, &i.LastSeenAt); err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	return out, rows.Err()
}

// CloseIssue closes an open issue. A later report of the same theme opens a
// new one, so a regression is visible instead of reviving old context.
func (m *Moderator) CloseIssue(ctx context.Context, id, operator string) error {
	if strings.TrimSpace(operator) == "" {
		return fmt.Errorf("moderate: operator is required")
	}
	tag, err := m.pool.Exec(ctx, `
		UPDATE `+m.t.issues+` SET status = 'closed', closed_at = now(), closed_by = $3
		WHERE id = $1 AND tenant_id = $2 AND status = 'open'`, id, m.tenant, operator)
	if err != nil {
		if isInvalidUUID(err) {
			return ErrNotFound
		}
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
