package clickhouse

import (
	"context"
	"fmt"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
)

// MaxExcludedContentIDs caps per-actor seen/hidden content ID sets returned by
// SubjectExclusions.
const MaxExcludedContentIDs = activity.MaxExcludedContentIDs

const exclusionsTimeout = 6 * time.Second

// Compile-time check that *Store implements activity.ExclusionStore.
var _ activity.ExclusionStore = (*Store)(nil)

// SubjectExclusions returns the sets of content UUIDs seen (open/progress) and
// currently hidden (latest hide action has value == 1; cross-day hide(1) ->
// unhide(0) is not hidden) for subjects (plus any linked anonymous subjects)
// in [from, to), respecting GDPR erasures and bounded by limit (capped at
// MaxExcludedContentIDs).
func (st *Store) SubjectExclusions(
	ctx context.Context,
	scope string,
	subjects []uuid.UUID,
	links []activity.Link,
	from, to time.Time,
	wantSeen, wantHidden bool,
	limit int,
) (seen, hidden map[uuid.UUID]struct{}, err error) {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		return nil, nil, fmt.Errorf("clickhouse: subject exclusions requires a scope")
	}
	if len(subjects) == 0 || (!wantSeen && !wantHidden) {
		return nil, nil, nil
	}
	if limit <= 0 || limit > MaxExcludedContentIDs {
		limit = MaxExcludedContentIDs
	}

	subjectSet := make(map[uuid.UUID]struct{}, len(subjects)+len(links))
	allSubjects := make([]uuid.UUID, 0, len(subjects)+len(links))
	addSubj := func(id uuid.UUID) {
		if id == uuid.Nil {
			return
		}
		if _, dup := subjectSet[id]; dup {
			return
		}
		subjectSet[id] = struct{}{}
		allSubjects = append(allSubjects, id)
	}
	for _, s := range subjects {
		addSubj(s)
	}
	for _, l := range links {
		if _, matched := subjectSet[l.Account]; matched {
			addSubj(l.Anonymous)
		}
	}
	if len(allSubjects) == 0 {
		return nil, nil, nil
	}

	table, err := ext.NewTable("ui_subjects", ext.Column("subject", "UUID"))
	if err != nil {
		return nil, nil, fmt.Errorf("clickhouse: subject exclusions table: %w", err)
	}
	for _, id := range allSubjects {
		if err := table.Append(id); err != nil {
			return nil, nil, fmt.Errorf("clickhouse: subject exclusions append: %w", err)
		}
	}

	ctx, cancel := context.WithTimeout(ctx, exclusionsTimeout)
	defer cancel()
	ctx = ch.Context(ctx, ch.WithExternalTable(table))

	having := "(seen OR hidden)"
	if wantSeen && !wantHidden {
		having = "seen"
	} else if !wantSeen && wantHidden {
		having = "hidden"
	}

	q := fmt.Sprintf(`SELECT content_id,
 toBool(countIf(action IN ('open', 'progress')) > 0) AS seen,
 toBool(countIf(action = 'hide') > 0 AND argMaxIf(value, ts, action = 'hide') = 1) AS hidden
FROM %s.activity
WHERE tenant = ? AND ts >= ? AND ts < ? AND action IN ('open', 'progress', 'hide')
 AND content_id != %s
 AND subject IN (SELECT subject FROM ui_subjects)
 AND %s
GROUP BY content_id
HAVING %s
ORDER BY max(ts) DESC
LIMIT %d
SETTINGS max_execution_time = 5`, st.db, zeroUUID, st.notErased("subject"), having, limit)

	rows, err := st.conn.Query(ctx, q, scope, from.UTC(), to.UTC(), scope)
	if err != nil {
		return nil, nil, fmt.Errorf("clickhouse: subject exclusions: %w", err)
	}
	defer rows.Close()

	if wantSeen {
		seen = make(map[uuid.UUID]struct{})
	}
	if wantHidden {
		hidden = make(map[uuid.UUID]struct{})
	}
	for rows.Next() {
		var cid uuid.UUID
		var isSeen, isHidden bool
		if err := rows.Scan(&cid, &isSeen, &isHidden); err != nil {
			return nil, nil, fmt.Errorf("clickhouse: subject exclusions scan: %w", err)
		}
		if wantSeen && isSeen {
			seen[cid] = struct{}{}
		}
		if wantHidden && isHidden {
			hidden[cid] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("clickhouse: subject exclusions rows: %w", err)
	}
	return seen, hidden, nil
}
