package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/open-rails/user-intelligence/activity"
)

// Rollup and erasure schedule constants ported verbatim from contentkit v0.158.0:
// today's rollups rebuild every RollupEvery, yesterday's closes once more
// CloseDelay after midnight UTC once its last rows have landed, and erased
// activity is deleted every EraseEvery with an EraseOverlap safety lookback.
const (
	RollupEvery  = time.Hour
	CloseDelay   = 15 * time.Minute
	EraseEvery   = 24 * time.Hour
	EraseOverlap = 24 * time.Hour

	defaultJobTick = 5 * time.Minute
)

// LinksProvider supplies anonymous-to-account subject links for a scope.
// *behavior/postgres.Store.ListVisitorLinks satisfies LinksProvider directly.
type LinksProvider func(ctx context.Context, scope string, since time.Time) ([]activity.Link, error)

// AudienceProvider computes the polarizing-tag audience for a scope and day.
// When nil, every reader (except those who disliked with reason "not_into") is
// treated as in-audience.
type AudienceProvider func(ctx context.Context, scope string, day time.Time, links []activity.Link) (activity.Audience, error)

type jobScopeState struct {
	closedAt        time.Time
	rolledUpAt      time.Time
	erasedAt        time.Time
	erasuresThrough time.Time
}

// Job is the background daily-rollup and GDPR-erasure worker for ClickHouse.
// Every operation is idempotent: repeating a rollup writes a newer generation
// and deletes older ones, and repeating DeleteErased is a no-op.
type Job struct {
	// Scope is a single tenant scope (used when Scopes is empty).
	Scope string
	// Scopes lists multiple tenant scopes to maintain (overrides Scope when non-empty).
	Scopes []string
	// Store returns the live ClickHouse *Store, or nil while ClickHouse is down.
	Store func() *Store
	// Thresholds override activity.DefaultThresholds when non-zero.
	Thresholds activity.Thresholds
	// Links optionally loads anonymous->account subject links (e.g.
	// behavior/postgres.Store.ListVisitorLinks) so daily rollups stitch
	// anonymous reads into signed-in accounts.
	Links LinksProvider
	// Audience optionally computes polarizing-tag audiences per day.
	Audience AudienceProvider
	// OnRebuilt is invoked after a day's rollups rebuild (for example to
	// invalidate or warm LazyRankingsCache); errors are logged and do not abort
	// the job.
	OnRebuilt func(ctx context.Context, scope string, day time.Time) error
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
	// Log overrides slog.Default().
	Log *slog.Logger

	mu    sync.Mutex
	state map[string]*jobScopeState
}

// RunOnce executes any due daily rollups (yesterday's post-midnight close and
// today's hourly rebuild) and due GDPR erasure deletes across all configured
// scopes. Returns ErrDown when Store() is nil.
func (j *Job) RunOnce(ctx context.Context) error {
	if j == nil || j.Store == nil {
		return ErrDown
	}
	ch := j.Store()
	if ch == nil {
		return ErrDown
	}
	scopes := j.scopes()
	if len(scopes) == 0 {
		return fmt.Errorf("clickhouse: job requires at least one scope")
	}

	now := j.now().UTC().Truncate(time.Second)
	today := utcDay(now)
	closing := today.Add(CloseDelay)
	log := j.logger()

	var errs []error
	for _, scope := range scopes {
		st := j.scopeState(scope)

		if !now.Before(closing) && (st.closedAt.IsZero() || st.closedAt.Before(closing)) {
			yesterday := today.AddDate(0, 0, -1)
			if err := j.rebuildDay(ctx, ch, scope, yesterday, now); err != nil {
				errs = append(errs, fmt.Errorf("scope %s close %s: %w", scope, yesterday.Format(time.DateOnly), err))
				continue
			}
			j.setClosedAt(scope, now)
		}

		if st.rolledUpAt.IsZero() || now.Sub(st.rolledUpAt) >= RollupEvery {
			if err := j.rebuildDay(ctx, ch, scope, today, now); err != nil {
				errs = append(errs, fmt.Errorf("scope %s rollup %s: %w", scope, today.Format(time.DateOnly), err))
				continue
			}
			j.setRolledUpAt(scope, now)
		}

		if st.erasedAt.IsZero() || now.Sub(st.erasedAt) >= EraseEvery {
			var since time.Time
			if !st.erasuresThrough.IsZero() {
				since = st.erasuresThrough.Add(-EraseOverlap)
			}
			newest, err := ch.DeleteErased(ctx, scope, since)
			if err != nil {
				log.Warn("user-intelligence: ClickHouse DeleteErased failed", "scope", scope, "err", err)
				errs = append(errs, fmt.Errorf("scope %s delete erased: %w", scope, err))
				continue
			}
			j.setErased(scope, now, newest)
		}
	}
	return errors.Join(errs...)
}

// RebuildDay explicitly rebuilds one scope's content_daily and audience_daily
// rollups for the UTC day containing day and invokes OnRebuilt if set.
func (j *Job) RebuildDay(ctx context.Context, scope string, day time.Time) error {
	if j == nil || j.Store == nil {
		return ErrDown
	}
	ch := j.Store()
	if ch == nil {
		return ErrDown
	}
	scope = strings.TrimSpace(scope)
	if scope == "" {
		return fmt.Errorf("clickhouse: scope is required")
	}
	return j.rebuildDay(ctx, ch, scope, utcDay(day), j.now().UTC())
}

// Run ticks every tickEvery (default 5m) calling RunOnce until ctx is
// cancelled. Errors are logged and retried on the next tick.
func (j *Job) Run(ctx context.Context, tickEvery time.Duration) error {
	if tickEvery <= 0 {
		tickEvery = defaultJobTick
	}
	log := j.logger()
	runStep := func() {
		if err := j.RunOnce(ctx); err != nil && ctx.Err() == nil {
			if errors.Is(err, ErrDown) {
				log.Debug("user-intelligence: ClickHouse rollup job skipped while signal plane is down")
			} else {
				log.Warn("user-intelligence: ClickHouse rollup job failed; will retry", "err", err)
			}
		}
	}
	runStep()
	t := time.NewTicker(tickEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			runStep()
		}
	}
}

func (j *Job) rebuildDay(ctx context.Context, ch *Store, scope string, day, generation time.Time) error {
	var links []activity.Link
	if j.Links != nil {
		var err error
		links, err = j.Links(ctx, scope, time.Time{})
		if err != nil {
			return fmt.Errorf("load visitor links: %w", err)
		}
	}
	var aud activity.Audience
	if j.Audience != nil {
		var err error
		aud, err = j.Audience(ctx, scope, day, links)
		if err != nil {
			return fmt.Errorf("load audience: %w", err)
		}
	}
	if err := ch.RebuildDay(ctx, scope, j.thresholds(), day, links, aud, generation); err != nil {
		return err
	}
	if j.OnRebuilt != nil {
		if err := j.OnRebuilt(ctx, scope, day); err != nil {
			j.logger().Warn("user-intelligence: OnRebuilt callback failed", "scope", scope, "day", day.Format(time.DateOnly), "err", err)
		}
	}
	return nil
}

func (j *Job) scopes() []string {
	if len(j.Scopes) > 0 {
		out := make([]string, 0, len(j.Scopes))
		for _, s := range j.Scopes {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	}
	if s := strings.TrimSpace(j.Scope); s != "" {
		return []string{s}
	}
	return nil
}

func (j *Job) thresholds() activity.Thresholds {
	if j.Thresholds == (activity.Thresholds{}) {
		return activity.DefaultThresholds
	}
	return j.Thresholds
}

func (j *Job) now() time.Time {
	if j.Now != nil {
		return j.Now()
	}
	return time.Now()
}

func (j *Job) logger() *slog.Logger {
	if j.Log != nil {
		return j.Log
	}
	return slog.Default()
}

func (j *Job) scopeState(scope string) jobScopeState {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.state == nil {
		j.state = make(map[string]*jobScopeState)
	}
	st, ok := j.state[scope]
	if !ok {
		st = &jobScopeState{}
		j.state[scope] = st
	}
	return *st
}

func (j *Job) setClosedAt(scope string, at time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.state == nil {
		j.state = make(map[string]*jobScopeState)
	}
	if j.state[scope] == nil {
		j.state[scope] = &jobScopeState{}
	}
	j.state[scope].closedAt = at
}

func (j *Job) setRolledUpAt(scope string, at time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.state == nil {
		j.state = make(map[string]*jobScopeState)
	}
	if j.state[scope] == nil {
		j.state[scope] = &jobScopeState{}
	}
	j.state[scope].rolledUpAt = at
}

func (j *Job) setErased(scope string, at, newest time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.state == nil {
		j.state = make(map[string]*jobScopeState)
	}
	if j.state[scope] == nil {
		j.state[scope] = &jobScopeState{}
	}
	j.state[scope].erasedAt = at
	if !newest.IsZero() && newest.After(j.state[scope].erasuresThrough) {
		j.state[scope].erasuresThrough = newest
	}
}
