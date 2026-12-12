package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/journey"
)

var _ journey.AdminStore = (*Store)(nil)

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

	def, err := scanFunnel(s.readPool.QueryRow(ctx,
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

	rows, err := s.readPool.Query(ctx,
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

	numSteps := len(steps)
	stepConds := make([]string, numSteps)
	maskParts := make([]string, numSteps)
	for i, st := range steps {
		parts := []string{`kind=` + arg(string(st.Event))}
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

	var winArg string
	if windowSec > 0 {
		winArg = arg(windowSec)
	}

	const actorExpr = `CASE WHEN user_id IS NOT NULL THEN 'u:' || user_id::text ELSE 'v:' || encode(visitor_hash, 'hex') END`
	countExprs := make([]string, numSteps)
	for i := 0; i < numSteps; i++ {
		countExprs[i] = fmt.Sprintf(`count(*) FILTER (WHERE r%d)::bigint`, i)
	}
	countList := strings.Join(countExprs, `, `)

	matchedHeader := `matched AS (`
	if norm.Grain != "" {
		matchedHeader = `matched AS MATERIALIZED (`
	}
	ctes := []string{
		matchedHeader + `
	SELECT ` + actorExpr + ` AS actor, occurred_at, id, (` + strings.Join(maskParts, ` + `) + `)::integer AS step_mask
	FROM ` + s.events + `
	WHERE ` + where + ` AND (` + strings.Join(stepConds, ` OR `) + `)
)`,
	}
	ctes = append(ctes, buildFunnelStepCTEs(
		`matched`, `o`, `actor`,
		`CASE WHEN (step_mask & 1) <> 0 THEN occurred_at END`,
		numSteps, winArg,
	)...)

	var query string
	if norm.Grain == "" {
		query = `WITH ` + strings.Join(ctes, ",\n") + `
SELECT ` + countList + `
FROM o_actors`
	} else {
		bucketExpr := `date_trunc('` + norm.Grain + `', occurred_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'`
		mBucketExpr := `date_trunc('` + norm.Grain + `', m.occurred_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'`
		bucketSpan := `interval '1 hour'`
		if norm.Grain == "day" {
			// Use a fixed 24-hour span rather than interval '1 day' so DST
			// spring-forward under non-UTC session time zones never shrinks a
			// UTC day bucket to 23 hours.
			bucketSpan = `interval '24 hours'`
		}
		var upperBound string
		if winArg != "" {
			upperBound = ` AND m.occurred_at <= eb.bucket + ` + bucketSpan + ` + (` + winArg + ` * interval '1 second')`
		} else if norm.Grain == "hour" {
			upperBound = ` AND m.occurred_at <= eb.bucket + interval '31 days'`
		} else {
			upperBound = ` AND m.occurred_at <= eb.bucket + interval '366 days'`
		}
		ctes = append(ctes,
			`entry_buckets AS (
	SELECT DISTINCT actor, `+bucketExpr+` AS bucket
	FROM matched
	WHERE (step_mask & 1) <> 0
)`,
			`b_base AS (
	SELECT eb.bucket, m.actor, m.occurred_at, m.id, m.step_mask, `+mBucketExpr+` AS ev_bucket
	FROM entry_buckets eb
	JOIN matched m
	  ON m.actor = eb.actor
	 AND m.occurred_at >= eb.bucket`+upperBound+`
)`,
		)
		ctes = append(ctes, buildFunnelStepCTEs(
			`b_base`, `b`, `bucket, actor`,
			`CASE WHEN (step_mask & 1) <> 0 AND ev_bucket = bucket THEN occurred_at END`,
			numSteps, winArg,
		)...)
		query = `WITH ` + strings.Join(ctes, ",\n") + `
SELECT NULL::timestamptz AS bucket, ` + countList + `
FROM o_actors
UNION ALL
SELECT bucket, ` + countList + `
FROM b_actors
GROUP BY bucket
ORDER BY bucket ASC NULLS FIRST`
	}

	overallCounts := make([]int64, numSteps)
	var buckets []journey.EvaluatedBucket
	if norm.Grain != "" {
		buckets = make([]journey.EvaluatedBucket, 0)
	}

	if norm.Grain == "" {
		dest := make([]any, numSteps)
		for i := range overallCounts {
			dest[i] = &overallCounts[i]
		}
		if err := s.readPool.QueryRow(ctx, query, args...).Scan(dest...); err != nil {
			return journey.EvaluatedFunnel{}, fmt.Errorf("journey: evaluate funnel: %w", err)
		}
	} else {
		rows, err := s.readPool.Query(ctx, query, args...)
		if err != nil {
			return journey.EvaluatedFunnel{}, fmt.Errorf("journey: evaluate funnel: %w", err)
		}
		defer rows.Close()

		rowCounts := make([]int64, numSteps)
		dest := make([]any, numSteps+1)
		for rows.Next() {
			var b *time.Time
			dest[0] = &b
			for i := range rowCounts {
				rowCounts[i] = 0
				dest[i+1] = &rowCounts[i]
			}
			if err := rows.Scan(dest...); err != nil {
				return journey.EvaluatedFunnel{}, fmt.Errorf("journey: evaluate funnel scan: %w", err)
			}
			if b == nil {
				copy(overallCounts, rowCounts)
			} else {
				buckets = append(buckets, journey.EvaluatedBucket{
					Bucket: b.UTC(),
					Steps:  journey.ComputeEvaluatedSteps(steps, rowCounts),
				})
			}
		}
		if err := rows.Err(); err != nil {
			return journey.EvaluatedFunnel{}, fmt.Errorf("journey: evaluate funnel rows: %w", err)
		}
	}

	return journey.EvaluatedFunnel{
		Slug:          slug,
		Name:          name,
		WindowSeconds: windowSec,
		From:          norm.From,
		To:            norm.To,
		Grain:         norm.Grain,
		Steps:         journey.ComputeEvaluatedSteps(steps, overallCounts),
		Buckets:       buckets,
	}, nil
}

// buildFunnelStepCTEs emits strict ordered step-evaluation CTEs using SQL
// window functions (ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) so each
// event can advance at most one step strictly after an earlier matched event,
// preserving exact timestamp-tie, overlapping-step, and re-entry window semantics.
func buildFunnelStepCTEs(baseCTE, prefix, keyCols, s0Expr string, numSteps int, winArg string) []string {
	ctes := make([]string, 0, numSteps+1)
	ctes = append(ctes, fmt.Sprintf(`%s_s0 AS (
	SELECT %s, occurred_at, id, step_mask, (%s) AS s0
	FROM %s
)`, prefix, keyCols, s0Expr, baseCTE))

	carryCols := []string{"s0"}
	for i := 1; i < numSteps; i++ {
		prevCTE := fmt.Sprintf("%s_s%d", prefix, i-1)
		curCTE := fmt.Sprintf("%s_s%d", prefix, i)
		prevCol := fmt.Sprintf("prev_s%d", i-1)
		carry := strings.Join(carryCols, ", ")
		var winClause string
		if winArg != "" {
			winClause = fmt.Sprintf(" AND occurred_at <= %s + (%s * interval '1 second')", prevCol, winArg)
		}
		ctes = append(ctes, fmt.Sprintf(`%s AS (
	SELECT %s, occurred_at, id, step_mask, %s,
		CASE WHEN (step_mask & %d) <> 0 AND %s IS NOT NULL%s
			THEN %s
		END AS s%d
	FROM (
		SELECT %s, occurred_at, id, step_mask, %s,
			max(s%d) OVER (PARTITION BY %s ORDER BY occurred_at ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS %s
		FROM %s
	) t
)`, curCTE, keyCols, carry, 1<<i, prevCol, winClause, prevCol, i, keyCols, carry, i-1, keyCols, prevCol, prevCTE))
		carryCols = append(carryCols, fmt.Sprintf("s%d", i))
	}

	boolExprs := make([]string, numSteps)
	for i := 0; i < numSteps; i++ {
		boolExprs[i] = fmt.Sprintf("bool_or(s%d IS NOT NULL) AS r%d", i, i)
	}
	ctes = append(ctes, fmt.Sprintf(`%s_actors AS (
	SELECT %s, %s
	FROM %s_s%d
	GROUP BY %s
)`, prefix, keyCols, strings.Join(boolExprs, ", "), prefix, numSteps-1, keyCols))
	return ctes
}
