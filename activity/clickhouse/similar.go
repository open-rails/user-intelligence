package clickhouse

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	similarTimeout         = 6 * time.Second
	defaultMaxSeedReaders  = 5000
	defaultMinCoReaders    = 2
	defaultMaxCoEngagedIDs = 200
)

// CoEngagedContent is one co-engaged item returned by Store.CoEngagement.
type CoEngagedContent struct {
	ContentKind string
	ContentID   string
	CoReaders   uint64
}

// CoEngagement finds up to limit content items co-engaged by at least
// minCoReaders distinct subjects who positively engaged with seedContentID in
// [from, to), sampling up to maxSeedReaders distinct seed readers and honoring
// GDPR erasures. Bounded by max_execution_time = 5s and 512 MiB memory.
func (st *Store) CoEngagement(
	ctx context.Context,
	scope string,
	seedContentID uuid.UUID,
	from, to time.Time,
	maxSeedReaders, minCoReaders, limit int,
) ([]CoEngagedContent, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" || seedContentID == uuid.Nil {
		return nil, fmt.Errorf("clickhouse: co-engagement requires scope and seed content ID")
	}
	if maxSeedReaders <= 0 || maxSeedReaders > defaultMaxSeedReaders {
		maxSeedReaders = defaultMaxSeedReaders
	}
	if minCoReaders <= 0 {
		minCoReaders = defaultMinCoReaders
	}
	if limit <= 0 || limit > defaultMaxCoEngagedIDs {
		limit = defaultMaxCoEngagedIDs
	}

	ctx, cancel := context.WithTimeout(ctx, similarTimeout)
	defer cancel()

	q := fmt.Sprintf(`WITH seed_readers AS (
 SELECT DISTINCT subject
 FROM %s.activity
 WHERE tenant = ?
  AND ts >= ? AND ts < ?
  AND content_id = toUUID(?)
  AND action IN ('open', 'progress', 'favorite', 'reaction')
  AND (action != 'reaction' OR value > 0)
  AND %s
 LIMIT %d
)
SELECT content_kind, toString(content_id), uniqExact(subject) AS co_readers
FROM %s.activity
WHERE tenant = ?
 AND ts >= ? AND ts < ?
 AND content_id != toUUID(?)
 AND content_id != %s
 AND action IN ('open', 'progress', 'favorite', 'reaction')
 AND (action != 'reaction' OR value > 0)
 AND subject IN (SELECT subject FROM seed_readers)
 AND %s
GROUP BY content_kind, content_id
HAVING co_readers >= %d
ORDER BY co_readers DESC, content_id ASC
LIMIT %d
SETTINGS max_execution_time = 5, max_memory_usage = 536870912`,
		st.db, st.notErased("subject"), maxSeedReaders,
		st.db, zeroUUID, st.notErased("subject"), minCoReaders, limit,
	)

	seedStr := seedContentID.String()
	rows, err := st.conn.Query(ctx, q,
		scope, from.UTC(), to.UTC(), seedStr, scope,
		scope, from.UTC(), to.UTC(), seedStr, scope,
	)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: co-engagement: %w", err)
	}
	defer rows.Close()

	out := make([]CoEngagedContent, 0)
	for rows.Next() {
		var row CoEngagedContent
		if err := rows.Scan(&row.ContentKind, &row.ContentID, &row.CoReaders); err != nil {
			return nil, fmt.Errorf("clickhouse: co-engagement scan: %w", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: co-engagement rows: %w", err)
	}
	return out, nil
}

func coEngagementCacheKey(scope string, seedContentID uuid.UUID, from, to time.Time) string {
	return scope + "\x00" + seedContentID.String() + "\x00" + from.UTC().Format(time.DateOnly) + "\x00" + to.UTC().Format(time.DateOnly)
}

func (r *Recommender) cachedCoEngagement(ctx context.Context, ch *Store, scope string, seedContentID uuid.UUID, from, to, now time.Time) ([]CoEngagedContent, error) {
	if r.cacheTTL <= 0 || r.coCache == nil {
		return ch.CoEngagement(ctx, scope, seedContentID, from, to, defaultMaxSeedReaders, defaultMinCoReaders, defaultMaxCoEngagedIDs)
	}
	key := coEngagementCacheKey(scope, seedContentID, from, to)
	return r.coCache.GetOrLoad(key, key, scope, r.cacheTTL, now, func() ([]CoEngagedContent, error) {
		return ch.CoEngagement(ctx, scope, seedContentID, from, to, defaultMaxSeedReaders, defaultMinCoReaders, defaultMaxCoEngagedIDs)
	})
}
