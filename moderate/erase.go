package moderate

import (
	"context"
	"fmt"
)

// EraseSubjects deletes everything this module retains about the given
// actors: their submissions, and by cascade every verdict, proposal and issue
// link that hangs off them. Issue report counts are recomputed so a closed
// account cannot keep inflating an operator's queue.
func (m *Moderator) EraseSubjects(ctx context.Context, tenant string, actors []string) (int64, error) {
	if tenant != m.tenant {
		return 0, fmt.Errorf("moderate: erasure for tenant %q on a moderator bound to %q", tenant, m.tenant)
	}
	if len(actors) == 0 {
		return 0, nil
	}
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	// The issues these submissions reported, captured before the cascade.
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT r.issue_id::text
		FROM `+m.t.issueReports+` r JOIN `+m.t.submissions+` s ON s.id = r.submission_id
		WHERE s.tenant_id = $1 AND s.actor = ANY($2::text[])`, m.tenant, actors)
	if err != nil {
		return 0, err
	}
	var issues []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		issues = append(issues, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, `DELETE FROM `+m.t.submissions+`
		WHERE tenant_id = $1 AND actor = ANY($2::text[])`, m.tenant, actors)
	if err != nil {
		return 0, err
	}
	if len(issues) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE `+m.t.issues+` i
			SET report_count = (SELECT count(*) FROM `+m.t.issueReports+` r WHERE r.issue_id = i.id)
			WHERE i.id = ANY($1::uuid[])`, issues); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Retained counts what is still stored for a subject; erasure tests assert it
// reaches zero.
func (m *Moderator) Retained(ctx context.Context, actor string) (int, error) {
	var n int
	err := m.pool.QueryRow(ctx, `SELECT count(*) FROM `+m.t.submissions+`
		WHERE tenant_id = $1 AND actor = $2`, m.tenant, actor).Scan(&n)
	return n, err
}
