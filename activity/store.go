package activity

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Writer is a non-blocking, batched activity intake buffer (typically backed
// by ClickHouse). Requests enqueue rows via Add and return immediately while a
// background goroutine flushes batches periodically.
type Writer interface {
	Add(scope string, rows ...Row)
	Flush(ctx context.Context) error
	Start()
	Close(ctx context.Context) error
}

// Eraser records GDPR subject erasures immediately (filtering read queries)
// and deletes erased rows asynchronously in batches.
type Eraser interface {
	Erase(ctx context.Context, scope string, subjects []uuid.UUID, at time.Time) error
	DeleteErased(ctx context.Context, scope string, since time.Time) (time.Time, error)
}

// MaxExcludedContentIDs caps per-actor seen/hidden content exclusion sets
// returned by ExclusionStore.SubjectExclusions.
const MaxExcludedContentIDs = 10_000

// ExclusionStore is an optional interface implemented by activity stores that
// support fast per-actor seen and hidden content ID lookups.
type ExclusionStore interface {
	SubjectExclusions(ctx context.Context, scope string, subjects []uuid.UUID, links []Link, from, to time.Time, wantSeen, wantHidden bool, limit int) (seen, hidden map[uuid.UUID]struct{}, err error)
}

// ForgetStore is an optional interface implemented by activity stores that
// support clearing a user's reading/hide history (open, progress, hide)
// without erasing their entire account.
type ForgetStore interface {
	Forget(ctx context.Context, scope string, subjects []uuid.UUID, contentKind string, contentIDs []uuid.UUID) error
}

// Store is the full ClickHouse activity log, daily rollup, popularity, and
// erasure contract implemented by the activity/clickhouse submodule.
type Store interface {
	Eraser
	Insert(ctx context.Context, scope string, rows []Row) (int, error)
	Outcomes(ctx context.Context, scope string, t Thresholds, subjects []uuid.UUID, links []Link, from, to time.Time) ([]Outcome, error)
	ActiveSubjects(ctx context.Context, scope string, day time.Time) ([]uuid.UUID, error)
	RebuildDay(ctx context.Context, scope string, t Thresholds, day time.Time, links []Link, audience Audience, generation time.Time) error
	Read(ctx context.Context, scope string, day time.Time) ([]uuid.UUID, error)
	Readers(ctx context.Context, scope string, day time.Time, contents []uuid.UUID, links []Link) ([]PersonContent, error)
	ActiveDays(ctx context.Context, scope string, from, to time.Time) (map[time.Time]map[string]uint64, error)
	Popularity(ctx context.Context, scope string, q PopularityQuery) ([]ContentPopularity, error)
	Forget(ctx context.Context, scope string, subjects []uuid.UUID, kind string, ids []uuid.UUID) error
	ForgetContents(ctx context.Context, scope string, ids []uuid.UUID) error
}
