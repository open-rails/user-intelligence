package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/journey"
)

const funnelColumns = `id::text,scope,slug,name,description,window_seconds,steps,created_at,updated_at`

func scanFunnel(row pgx.Row) (journey.FunnelDefinition, error) {
	var def journey.FunnelDefinition
	var stepsRaw []byte
	err := row.Scan(
		&def.ID,
		&def.Scope,
		&def.Slug,
		&def.Name,
		&def.Description,
		&def.WindowSeconds,
		&stepsRaw,
		&def.CreatedAt,
		&def.UpdatedAt,
	)
	if err != nil {
		return journey.FunnelDefinition{}, err
	}
	def.CreatedAt = def.CreatedAt.UTC()
	def.UpdatedAt = def.UpdatedAt.UTC()
	if err := json.Unmarshal(stepsRaw, &def.Steps); err != nil {
		return journey.FunnelDefinition{}, err
	}
	return def, nil
}

// SaveFunnel validates and upserts a named funnel definition keyed by (scope, slug).
// Updating an existing slug preserves its ID and CreatedAt while replacing Name,
// Description, WindowSeconds, Steps, and UpdatedAt.
func (s *Store) SaveFunnel(ctx context.Context, def journey.FunnelDefinition) (journey.FunnelDefinition, error) {
	norm, err := journey.ValidateFunnelDefinition(def)
	if err != nil {
		return journey.FunnelDefinition{}, err
	}
	stepsJSON, err := json.Marshal(norm.Steps)
	if err != nil {
		return journey.FunnelDefinition{}, fmt.Errorf("%w: marshal steps: %w", journey.ErrInvalid, err)
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	query := `INSERT INTO ` + s.funnels + ` (
	scope,slug,name,description,window_seconds,steps,created_at,updated_at
) VALUES (
	$1,$2,$3,$4,$5,$6::jsonb,$7,$7
)
ON CONFLICT (scope, slug) DO UPDATE SET
	name = EXCLUDED.name,
	description = EXCLUDED.description,
	window_seconds = EXCLUDED.window_seconds,
	steps = EXCLUDED.steps,
	updated_at = EXCLUDED.updated_at
RETURNING ` + funnelColumns

	saved, err := scanFunnel(s.pool.QueryRow(ctx, query,
		norm.Scope, norm.Slug, norm.Name, norm.Description, norm.WindowSeconds, stepsJSON, now,
	))
	if err != nil {
		return journey.FunnelDefinition{}, fmt.Errorf("journey: save funnel: %w", err)
	}
	return saved, nil
}

// GetFunnel loads a saved funnel definition by scope and slug.
// Returns an error wrapping journey.ErrNotFound when no matching funnel exists.
func (s *Store) GetFunnel(ctx context.Context, scope, slug string) (journey.FunnelDefinition, error) {
	scope, err := journey.ValidateScope(scope)
	if err != nil {
		return journey.FunnelDefinition{}, err
	}
	slug, err = journey.ValidateFunnelSlug(slug)
	if err != nil {
		return journey.FunnelDefinition{}, err
	}

	def, err := scanFunnel(s.pool.QueryRow(ctx,
		`SELECT `+funnelColumns+` FROM `+s.funnels+` WHERE scope=$1 AND slug=$2`,
		scope, slug,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return journey.FunnelDefinition{}, fmt.Errorf("%w: funnel %q", journey.ErrNotFound, slug)
	}
	if err != nil {
		return journey.FunnelDefinition{}, fmt.Errorf("journey: get funnel: %w", err)
	}
	return def, nil
}

// ListFunnels returns all saved funnel definitions in scope ordered by
// created_at ASC, slug ASC.
func (s *Store) ListFunnels(ctx context.Context, scope string) ([]journey.FunnelDefinition, error) {
	scope, err := journey.ValidateScope(scope)
	if err != nil {
		return nil, err
	}

	rows, err := s.pool.Query(ctx,
		`SELECT `+funnelColumns+` FROM `+s.funnels+` WHERE scope=$1 ORDER BY created_at ASC, slug ASC`,
		scope,
	)
	if err != nil {
		return nil, fmt.Errorf("journey: list funnels: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (journey.FunnelDefinition, error) {
		return scanFunnel(row)
	})
	if err != nil {
		return nil, fmt.Errorf("journey: list funnels scan: %w", err)
	}
	if out == nil {
		out = []journey.FunnelDefinition{}
	}
	return out, nil
}

// DeleteFunnel removes a saved funnel definition by scope and slug.
// Returns an error wrapping journey.ErrNotFound when no matching funnel exists.
func (s *Store) DeleteFunnel(ctx context.Context, scope, slug string) error {
	scope, err := journey.ValidateScope(scope)
	if err != nil {
		return err
	}
	slug, err = journey.ValidateFunnelSlug(slug)
	if err != nil {
		return err
	}

	tag, err := s.pool.Exec(ctx, `DELETE FROM `+s.funnels+` WHERE scope=$1 AND slug=$2`, scope, slug)
	if err != nil {
		return fmt.Errorf("journey: delete funnel: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: funnel %q", journey.ErrNotFound, slug)
	}
	return nil
}

type matchedEvent struct {
	occurredAt time.Time
	mask       int
}

// EvaluateFunnel computes strict ordered step conversion for either a saved
// funnel (identified by Scope + Slug) or an inline ad-hoc Steps definition.
// When Slug is set and WindowSeconds > 0, WindowSeconds overrides the saved
// funnel's conversion window for this query; 0 uses the saved window.
func (s *Store) EvaluateFunnel(ctx context.Context, p journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	norm, err := journey.ValidateEvaluateFunnelParams(p)
	if err != nil {
		return journey.EvaluatedFunnel{}, err
	}

	var (
		slug      string
		name      string
		steps     []journey.FunnelStepDef
		windowSec int
	)
	if norm.Slug != "" {
		def, err := s.GetFunnel(ctx, norm.Scope, norm.Slug)
		if err != nil {
			return journey.EvaluatedFunnel{}, err
		}
		slug = def.Slug
		name = def.Name
		steps = def.Steps
		windowSec = def.WindowSeconds
		if norm.WindowSeconds > 0 {
			windowSec = norm.WindowSeconds
		}
	} else {
		steps = norm.Steps
		windowSec = norm.WindowSeconds
	}

	args := []any{norm.Scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	where := `scope=$1`
	if !norm.From.IsZero() {
		where += ` AND occurred_at>=` + arg(norm.From)
	}
	if !norm.To.IsZero() {
		where += ` AND occurred_at<` + arg(norm.To)
	}
	if norm.Country != "" {
		where += ` AND country=` + arg(norm.Country)
	}
	if norm.Source != "" {
		where += ` AND utm_source=` + arg(norm.Source)
	}
	if norm.Campaign != "" {
		where += ` AND utm_campaign=` + arg(norm.Campaign)
	}
	if norm.ProductKey != "" {
		where += ` AND product_key=` + arg(norm.ProductKey)
	}
	if norm.SignedIn != nil {
		where += ` AND signed_in=` + arg(*norm.SignedIn)
	}

	stepConds := make([]string, len(steps))
	maskParts := make([]string, len(steps))
	for i, st := range steps {
		parts := []string{`kind=` + arg(string(st.Kind))}
		if st.Path != "" {
			if strings.HasSuffix(st.Path, "*") {
				parts = append(parts, `starts_with(path,`+arg(strings.TrimSuffix(st.Path, "*"))+`)`)
			} else {
				parts = append(parts, `path=`+arg(st.Path))
			}
		}
		if st.CTA != "" {
			parts = append(parts, `coalesce(properties->>'cta','')=`+arg(st.CTA))
		}
		if st.ProductKey != "" {
			parts = append(parts, `product_key=`+arg(st.ProductKey))
		}
		if st.SignedIn != nil {
			parts = append(parts, `signed_in=`+arg(*st.SignedIn))
		}
		cond := `(` + strings.Join(parts, ` AND `) + `)`
		stepConds[i] = cond
		maskParts[i] = fmt.Sprintf(`CASE WHEN %s THEN %d ELSE 0 END`, cond, 1<<i)
	}

	const actorExpr = `CASE WHEN user_id IS NOT NULL THEN 'u:' || user_id::text ELSE 'v:' || visitor_hash END`
	query := `SELECT ` + actorExpr + ` AS actor, occurred_at, (` + strings.Join(maskParts, ` + `) + `)::integer AS step_mask
FROM ` + s.events + `
WHERE ` + where + ` AND (` + strings.Join(stepConds, ` OR `) + `)
ORDER BY actor ASC, occurred_at ASC, id ASC`

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return journey.EvaluatedFunnel{}, fmt.Errorf("journey: evaluate funnel: %w", err)
	}
	defer rows.Close()

	numSteps := len(steps)
	windowDur := time.Duration(windowSec) * time.Second
	overallCounts := make([]int64, numSteps)
	var bucketCounts map[time.Time][]int64
	if norm.Grain != "" {
		bucketCounts = map[time.Time][]int64{}
	}

	var (
		currentActor string
		hasActor     bool
		actorEvents  []matchedEvent
	)

	flushActor := func() {
		if len(actorEvents) == 0 {
			return
		}
		overallMax := evalFunnelSequence(actorEvents, numSteps, windowDur, time.Time{}, "")
		for i := 0; i <= overallMax; i++ {
			overallCounts[i]++
		}
		if norm.Grain == "" || overallMax < 0 {
			return
		}
		// Collect distinct entry buckets (where step 0 occurred) for this actor.
		var entryBuckets []time.Time
		for _, ev := range actorEvents {
			if ev.mask&1 == 0 {
				continue
			}
			b := truncateBucket(ev.occurredAt, norm.Grain)
			if len(entryBuckets) == 0 || !entryBuckets[len(entryBuckets)-1].Equal(b) {
				entryBuckets = append(entryBuckets, b)
			}
		}
		if len(entryBuckets) == 1 {
			b := entryBuckets[0]
			bc := bucketCounts[b]
			if bc == nil {
				bc = make([]int64, numSteps)
				bucketCounts[b] = bc
			}
			for i := 0; i <= overallMax; i++ {
				bc[i]++
			}
			return
		}
		for _, b := range entryBuckets {
			bMax := evalFunnelSequence(actorEvents, numSteps, windowDur, b, norm.Grain)
			if bMax < 0 {
				continue
			}
			bc := bucketCounts[b]
			if bc == nil {
				bc = make([]int64, numSteps)
				bucketCounts[b] = bc
			}
			for i := 0; i <= bMax; i++ {
				bc[i]++
			}
		}
	}

	for rows.Next() {
		var actor string
		var occurredAt time.Time
		var mask int
		if err := rows.Scan(&actor, &occurredAt, &mask); err != nil {
			return journey.EvaluatedFunnel{}, fmt.Errorf("journey: evaluate funnel scan: %w", err)
		}
		occurredAt = occurredAt.UTC()
		if hasActor && actor != currentActor {
			flushActor()
			actorEvents = actorEvents[:0]
		}
		currentActor = actor
		hasActor = true
		actorEvents = append(actorEvents, matchedEvent{occurredAt: occurredAt, mask: mask})
	}
	if err := rows.Err(); err != nil {
		return journey.EvaluatedFunnel{}, fmt.Errorf("journey: evaluate funnel rows: %w", err)
	}
	flushActor()

	res := journey.EvaluatedFunnel{
		Slug:          slug,
		Name:          name,
		WindowSeconds: windowSec,
		From:          norm.From,
		To:            norm.To,
		Grain:         norm.Grain,
		Steps:         journey.ComputeEvaluatedSteps(steps, overallCounts),
	}

	if norm.Grain != "" {
		bucketTimes := make([]time.Time, 0, len(bucketCounts))
		for b := range bucketCounts {
			bucketTimes = append(bucketTimes, b)
		}
		slices.SortFunc(bucketTimes, time.Time.Compare)
		res.Buckets = make([]journey.EvaluatedBucket, len(bucketTimes))
		for i, b := range bucketTimes {
			res.Buckets[i] = journey.EvaluatedBucket{
				Bucket: b,
				Steps:  journey.ComputeEvaluatedSteps(steps, bucketCounts[b]),
			}
		}
	}

	return res, nil
}

func evalFunnelSequence(events []matchedEvent, numSteps int, window time.Duration, filterBucket time.Time, grain string) int {
	var startTimes [journey.MaxFunnelSteps]time.Time
	var hasStep [journey.MaxFunnelSteps]bool
	maxStep := -1

	for _, ev := range events {
		for s := numSteps - 1; s >= 1; s-- {
			if ev.mask&(1<<s) == 0 || !hasStep[s-1] {
				continue
			}
			t0 := startTimes[s-1]
			if window > 0 && ev.occurredAt.Sub(t0) > window {
				continue
			}
			if !hasStep[s] || t0.After(startTimes[s]) {
				startTimes[s] = t0
				hasStep[s] = true
			}
			if s > maxStep {
				maxStep = s
			}
		}
		if ev.mask&1 != 0 {
			if filterBucket.IsZero() || truncateBucket(ev.occurredAt, grain).Equal(filterBucket) {
				startTimes[0] = ev.occurredAt
				hasStep[0] = true
				if maxStep < 0 {
					maxStep = 0
				}
			}
		}
	}
	return maxStep
}

func truncateBucket(t time.Time, grain string) time.Time {
	t = t.UTC()
	if grain == "hour" {
		return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), 0, 0, 0, time.UTC)
	}
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}
