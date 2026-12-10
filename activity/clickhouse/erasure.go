package clickhouse

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
)

// Compile-time check that *Store implements activity.ForgetStore.
var _ activity.ForgetStore = (*Store)(nil)

// Erase records subjects in erasures; when erasures is replicated across
// multiple replicas (total_replicas > 1 in system.replicas), it executes a
// quorum insert so a down replica fails erasure rather than leaving it
// unrecorded there. On single-node deployments it runs a plain insert.
// From the moment Erase returns, every read of activity drops their rows, and
// DeleteErased removes them asynchronously. Idempotent.
func (st *Store) Erase(ctx context.Context, scope string, subjects []uuid.UUID, at time.Time) error {
	if len(subjects) == 0 {
		return nil
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	quorum, err := st.quorum(ctx)
	if err != nil {
		return err
	}
	values := make([]string, len(subjects))
	args := make([]any, 0, 3*len(subjects))
	atStr := at.UTC().Format(tsLayout)
	for i, s := range subjects {
		values[i] = "(?, ?, ?)"
		args = append(args, scope, s.String(), atStr)
	}
	q := "INSERT INTO " + st.db + ".erasures (tenant, subject, erased_at)"
	if quorum > 1 {
		q += fmt.Sprintf(" SETTINGS insert_quorum = %d, insert_quorum_parallel = 1", quorum)
	}
	if err := st.conn.Exec(ctx, q+" VALUES "+strings.Join(values, ", "), args...); err != nil {
		return fmt.Errorf("clickhouse: record erasures: %w", err)
	}
	return nil
}

// quorum returns the replica count Keeper expects for erasures (0 on
// non-replicated single-node tables).
func (st *Store) quorum(ctx context.Context) (uint32, error) {
	rows, err := st.conn.Query(ctx, "SELECT max(toUInt32(total_replicas)) FROM system.replicas WHERE database = ? AND table = 'erasures'", st.db)
	if err != nil {
		return 0, fmt.Errorf("clickhouse: erasure quorum: %w", err)
	}
	defer rows.Close()
	var n uint32
	if rows.Next() {
		if err := rows.Scan(&n); err != nil {
			return 0, err
		}
	}
	return n, rows.Err()
}

// eraseBatch bounds one lightweight DELETE's literal subject list.
const eraseBatch = 500

// DeleteErased deletes the activity rows of subjects erased at or after since
// in 500-subject batches using deterministic lightweight DELETEs. It returns
// the newest erased_at timestamp handled, or zero when there is none.
func (st *Store) DeleteErased(ctx context.Context, scope string, since time.Time) (time.Time, error) {
	where, args := "tenant = ?", []any{scope}
	if !since.IsZero() {
		where, args = where+" AND erased_at >= ?", append(args, since.UTC().Format(tsLayout))
	}
	rows, err := st.conn.Query(ctx, `SELECT subject, max(erased_at) FROM `+st.db+`.erasures WHERE `+where+` GROUP BY subject`, args...)
	if err != nil {
		return time.Time{}, fmt.Errorf("clickhouse: erased subjects: %w", err)
	}
	var subjects []uuid.UUID
	var newest time.Time
	for rows.Next() {
		var id uuid.UUID
		var at time.Time
		if err := rows.Scan(&id, &at); err != nil {
			rows.Close()
			return time.Time{}, err
		}
		subjects = append(subjects, id)
		if at.After(newest) {
			newest = at
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return time.Time{}, err
	}
	for start := 0; start < len(subjects); start += eraseBatch {
		chunk := uuidStrings(subjects[start:min(start+eraseBatch, len(subjects))])
		if err := st.conn.Exec(ctx, `DELETE FROM `+st.db+`.activity WHERE tenant = ? AND subject IN ?`, scope, chunk); err != nil {
			return time.Time{}, fmt.Errorf("clickhouse: delete erased activity: %w", err)
		}
	}
	return newest, nil
}

// Forget deletes subjects' reading/hide activity ('open', 'progress', 'hide')
// for the contents in ids and/or of contentKind (or all reading/hide history
// when both kind and ids are empty) without erasing the user account or
// non-reading actions (reactions, favorites, conversions, searches).
func (st *Store) Forget(ctx context.Context, scope string, subjects []uuid.UUID, kind string, ids []uuid.UUID) error {
	if len(subjects) == 0 {
		return nil
	}
	scope = strings.TrimSpace(scope)
	kind = strings.TrimSpace(kind)
	baseWhere := "tenant = ? AND subject IN ? AND action IN ('open', 'progress', 'hide')"
	baseArgs := []any{scope, uuidStrings(subjects)}
	if kind != "" {
		baseWhere += " AND content_kind = ?"
		baseArgs = append(baseArgs, kind)
	}
	if len(ids) == 0 {
		if err := st.conn.Exec(ctx, `DELETE FROM `+st.db+`.activity WHERE `+baseWhere, baseArgs...); err != nil {
			return fmt.Errorf("clickhouse: forget activity: %w", err)
		}
		return nil
	}
	for start := 0; start < len(ids); start += eraseBatch {
		chunk := uuidStrings(ids[start:min(start+eraseBatch, len(ids))])
		args := append(append([]any{}, baseArgs...), chunk)
		if err := st.conn.Exec(ctx, `DELETE FROM `+st.db+`.activity WHERE `+baseWhere+` AND content_id IN ?`, args...); err != nil {
			return fmt.Errorf("clickhouse: forget activity: %w", err)
		}
	}
	return nil
}

// ForgetContents deletes purged contents from both activity and content_daily.
func (st *Store) ForgetContents(ctx context.Context, scope string, ids []uuid.UUID) error {
	for start := 0; start < len(ids); start += 1000 {
		chunk := uuidStrings(ids[start:min(start+1000, len(ids))])
		for _, table := range []string{"activity", "content_daily"} {
			if err := st.conn.Exec(ctx, `DELETE FROM `+st.db+`.`+table+` WHERE tenant = ? AND content_id IN ?`, scope, chunk); err != nil {
				return fmt.Errorf("clickhouse: forget content in %s: %w", table, err)
			}
		}
	}
	return nil
}
