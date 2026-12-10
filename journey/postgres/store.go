// Package postgres evaluates buying-funnel analytics, drop-off classifications,
// high-intent non-buyer cohorts, and named click-funnels over User Intelligence's
// unified behavior_events stream on a host-owned PostgreSQL pool. Hosts migrate
// explicitly before use; this package never owns the host's pool.
package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	"github.com/open-rails/user-intelligence/journey"
)

const (
	defaultQueryLimit = 50
	maxQueryLimit     = 500

	canonicalFunnelKindsSQL = `'page_viewed','cta_clicked','auth_started','auth_completed','checkout_created','checkout_abandoned','checkout_paid','payment_failed'`
)

// Config binds a journey analytics store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// ReadPool optionally routes pure read-only queries to a read replica.
	// Nil falls back to the primary pool passed to New.
	ReadPool *pgxpool.Pool
	// Logger records store errors; nil uses slog.Default().
	Logger *slog.Logger
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Store queries buying-funnel analytics over behavior_events and persists
// operator-defined named click-funnels in journey_funnels.
type Store struct {
	pool         *pgxpool.Pool
	readPool     *pgxpool.Pool
	events       string
	funnels      string
	legacyEvents string
	legacyLinks  string
	log          *slog.Logger
	now          func() time.Time
}

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: PostgreSQL pool is required", journey.ErrInvalid)
	}
	schema, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	readPool := cfg.ReadPool
	if readPool == nil {
		readPool = pool
	}
	return &Store{
		pool:         pool,
		readPool:     readPool,
		events:       schema + `.behavior_events`,
		funnels:      schema + `.journey_funnels`,
		legacyEvents: schema + `.journey_events`,
		legacyLinks:  schema + `.journey_visitor_links`,
		log:          log,
		now:          now,
	}, nil
}

const eventColumns = `id::text,scope,occurred_at,kind,coalesce(user_id::text,''),coalesce(encode(visitor_hash,'hex'),''),coalesce(idempotency_key,''),signed_in,country,device_class,path,product_key,checkout_session_id,utm_source,utm_medium,utm_campaign,referrer,affiliate,properties`

func scanEvent(row pgx.Row) (journey.Event, error) {
	var ev journey.Event
	var propsRaw []byte
	err := row.Scan(
		&ev.ID,
		&ev.Scope,
		&ev.OccurredAt,
		&ev.Kind,
		&ev.UserID,
		&ev.VisitorHash,
		&ev.ExternalID,
		&ev.SignedIn,
		&ev.Country,
		&ev.DeviceClass,
		&ev.Path,
		&ev.ProductKey,
		&ev.CheckoutSessionID,
		&ev.Attribution.Source,
		&ev.Attribution.Medium,
		&ev.Attribution.Campaign,
		&ev.Attribution.Referrer,
		&ev.Attribution.Affiliate,
		&propsRaw,
	)
	if err != nil {
		return journey.Event{}, err
	}
	ev.OccurredAt = ev.OccurredAt.UTC()
	if len(propsRaw) > 0 {
		var m map[string]any
		if err := json.Unmarshal(propsRaw, &m); err != nil {
			return journey.Event{}, err
		}
		if len(m) > 0 {
			ev.Properties = m
		}
	}
	return ev, nil
}

// Funnel computes unique actor conversion counts and rates across the canonical
// 5-step buying funnel, with optional hourly or daily time buckets.
func (s *Store) Funnel(ctx context.Context, p journey.FunnelParams) (journey.FunnelResult, error) {
	scope, err := journey.ValidateScope(p.Scope)
	if err != nil {
		return journey.FunnelResult{}, err
	}
	grain := strings.ToLower(strings.TrimSpace(p.Grain))
	if grain != "" && grain != "hour" && grain != "day" {
		return journey.FunnelResult{}, fmt.Errorf("%w: grain must be hour, day, or empty", journey.ErrInvalid)
	}
	if !p.From.IsZero() && !p.To.IsZero() && !p.From.Before(p.To) {
		return journey.FunnelResult{}, fmt.Errorf("%w: from must precede to", journey.ErrInvalid)
	}
	country, err := journey.NormalizeCountry(p.Country)
	if err != nil {
		return journey.FunnelResult{}, err
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND kind IN ('page_viewed','cta_clicked','auth_completed','checkout_created','checkout_paid')`
	if !p.From.IsZero() {
		where += ` AND occurred_at>=` + arg(p.From.UTC())
	}
	if !p.To.IsZero() {
		where += ` AND occurred_at<` + arg(p.To.UTC())
	}
	if country != "" {
		where += ` AND country=` + arg(country)
	}
	if src := strings.TrimSpace(p.Source); src != "" {
		where += ` AND utm_source=` + arg(src)
	}
	if camp := strings.TrimSpace(p.Campaign); camp != "" {
		where += ` AND utm_campaign=` + arg(camp)
	}
	if pk := strings.TrimSpace(p.ProductKey); pk != "" {
		where += ` AND product_key=` + arg(pk)
	}
	if p.SignedIn != nil {
		where += ` AND signed_in=` + arg(*p.SignedIn)
	}

	const actorExpr = `CASE WHEN user_id IS NOT NULL THEN 'u:' || user_id::text ELSE 'v:' || encode(visitor_hash, 'hex') END`
	counts := make(map[journey.EventKind]int64, len(journey.FunnelSteps))
	var res journey.FunnelResult

	if grain == "" {
		rows, err := s.readPool.Query(ctx,
			`SELECT kind, count(DISTINCT `+actorExpr+`)::bigint FROM `+s.events+` WHERE `+where+` GROUP BY kind`,
			args...,
		)
		if err != nil {
			return journey.FunnelResult{}, fmt.Errorf("journey: funnel: %w", err)
		}
		for rows.Next() {
			var kind journey.EventKind
			var actors int64
			if err := rows.Scan(&kind, &actors); err != nil {
				rows.Close()
				return journey.FunnelResult{}, fmt.Errorf("journey: funnel scan: %w", err)
			}
			counts[kind] = actors
		}
		if err := rows.Err(); err != nil {
			return journey.FunnelResult{}, fmt.Errorf("journey: funnel rows: %w", err)
		}
		res.Steps = journey.ComputeFunnelSteps(counts)
		return res, nil
	}

	// Single scan computing both overall totals and time-bucketed counts.
	bucketExpr := `date_trunc('` + grain + `', occurred_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'`
	rows, err := s.readPool.Query(ctx,
		`SELECT grouping(bucket) AS is_total, bucket, kind, count(DISTINCT actor)::bigint
FROM (
	SELECT `+bucketExpr+` AS bucket, kind, `+actorExpr+` AS actor
	FROM `+s.events+`
	WHERE `+where+`
) t
GROUP BY GROUPING SETS ((kind), (bucket, kind))
ORDER BY is_total DESC, bucket ASC`,
		args...,
	)
	if err != nil {
		return journey.FunnelResult{}, fmt.Errorf("journey: funnel: %w", err)
	}
	var bucketOrder []time.Time
	bucketMap := map[time.Time]map[journey.EventKind]int64{}
	for rows.Next() {
		var isTotal int
		var b *time.Time
		var kind journey.EventKind
		var actors int64
		if err := rows.Scan(&isTotal, &b, &kind, &actors); err != nil {
			rows.Close()
			return journey.FunnelResult{}, fmt.Errorf("journey: funnel scan: %w", err)
		}
		if isTotal == 1 {
			counts[kind] = actors
			continue
		}
		bt := b.UTC()
		if _, ok := bucketMap[bt]; !ok {
			bucketOrder = append(bucketOrder, bt)
			bucketMap[bt] = make(map[journey.EventKind]int64, len(journey.FunnelSteps))
		}
		bucketMap[bt][kind] = actors
	}
	if err := rows.Err(); err != nil {
		return journey.FunnelResult{}, fmt.Errorf("journey: funnel rows: %w", err)
	}

	res.Steps = journey.ComputeFunnelSteps(counts)
	res.Buckets = make([]journey.FunnelBucket, len(bucketOrder))
	for i, bt := range bucketOrder {
		res.Buckets[i] = journey.FunnelBucket{
			Bucket: bt,
			Steps:  journey.ComputeFunnelSteps(bucketMap[bt]),
		}
	}

	return res, nil
}

// dropoffReasonSQL matches journey.ClassifyDropoff identically in Postgres SQL.
const dropoffReasonSQL = `CASE
	WHEN has_payment_failed THEN
		'payment_declined:' ||
		coalesce(nullif(lower(trim(coalesce(last_fail_props->>'decline_cause', last_fail_props->>'cause', ''))), ''), 'unknown') || ':' ||
		coalesce(nullif(lower(trim(coalesce(last_fail_props->>'decline_reason', last_fail_props->>'reason', last_fail_props->>'failure_code', ''))), ''), 'unknown')
	WHEN (has_abandoned
			AND coalesce(lower(trim(last_abandon_props->>'opened')), '') <> 'false'
			AND coalesce(lower(trim(last_abandon_props->>'stage')), '') <> 'not_opened'
			AND coalesce(lower(trim(last_abandon_props->>'abandon_reason')), '') <> 'not_opened')
		OR (has_checkout_created AND coalesce(lower(trim(last_checkout_props->>'opened')), '') = 'true') THEN
		'checkout_opened_not_submitted'
	WHEN has_checkout_created OR has_abandoned THEN
		'checkout_not_opened'
	WHEN has_auth_completed THEN
		'auth_to_checkout_drop'
	WHEN has_auth_started THEN
		'login_wall_drop'
	ELSE
		'pre_checkout_bounce'
END`

// HighIntentNonBuyers returns authenticated users in scope who recorded at
// least MinIntentEvents buying-funnel events without a checkout_paid event in
// the window, ordered by intent_count DESC, last_seen_at DESC.
func (s *Store) HighIntentNonBuyers(ctx context.Context, p journey.NonBuyerParams) ([]journey.NonBuyer, error) {
	scope, err := journey.ValidateScope(p.Scope)
	if err != nil {
		return nil, err
	}
	if !p.Since.IsZero() && !p.Until.IsZero() && !p.Since.Before(p.Until) {
		return nil, fmt.Errorf("%w: since must precede until", journey.ErrInvalid)
	}
	if p.MinIntentEvents < 0 {
		return nil, fmt.Errorf("%w: min_intent_events must be >= 0", journey.ErrInvalid)
	}
	minIntent := p.MinIntentEvents
	if minIntent == 0 {
		minIntent = 1
	}
	if p.Limit < 0 || p.Limit > maxQueryLimit {
		return nil, fmt.Errorf("%w: limit must be 0-%d", journey.ErrInvalid, maxQueryLimit)
	}
	limit := p.Limit
	if limit == 0 {
		limit = defaultQueryLimit
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND user_id IS NOT NULL AND kind IN (` + canonicalFunnelKindsSQL + `)`
	lateralTimeWhere := ``
	if !p.Since.IsZero() {
		a := arg(p.Since.UTC())
		where += ` AND occurred_at>=` + a
		lateralTimeWhere += ` AND e.occurred_at>=` + a
	}
	if !p.Until.IsZero() {
		a := arg(p.Until.UTC())
		where += ` AND occurred_at<` + a
		lateralTimeWhere += ` AND e.occurred_at<` + a
	}
	minArg := arg(minIntent)
	limitArg := arg(limit)

	query := `WITH top_users AS (
	SELECT
		user_id,
		count(*)::bigint AS intent_count,
		max(occurred_at) AS last_seen_at,
		bool_or(kind = 'payment_failed') AS has_payment_failed,
		bool_or(kind = 'checkout_abandoned') AS has_abandoned,
		bool_or(kind = 'checkout_created') AS has_checkout_created,
		bool_or(kind = 'auth_completed') AS has_auth_completed,
		bool_or(kind = 'auth_started') AS has_auth_started,
		bool_or(kind = 'cta_clicked') AS has_cta_clicked
	FROM ` + s.events + `
	WHERE ` + where + `
	GROUP BY user_id
	HAVING NOT bool_or(kind = 'checkout_paid')
	   AND count(*) >= ` + minArg + `
	ORDER BY intent_count DESC, last_seen_at DESC, user_id ASC
	LIMIT ` + limitArg + `
)
SELECT
	u.user_id::text,
	CASE
		WHEN u.has_payment_failed THEN 'payment_failed'
		WHEN u.has_abandoned THEN 'checkout_abandoned'
		WHEN u.has_checkout_created THEN 'checkout_created'
		WHEN u.has_auth_completed THEN 'auth_completed'
		WHEN u.has_auth_started THEN 'auth_started'
		WHEN u.has_cta_clicked THEN 'cta_clicked'
		ELSE 'page_viewed'
	END AS highest_step,
	` + dropoffReasonSQL + ` AS dropoff_reason,
	u.intent_count,
	coalesce(lp.product_key, '') AS last_product_key,
	coalesce(lc.country, '') AS last_country,
	coalesce(ls.utm_source, '') AS last_source,
	u.last_seen_at
FROM top_users u
LEFT JOIN LATERAL (
	SELECT properties AS last_fail_props
	FROM ` + s.events + ` e
	WHERE u.has_payment_failed
	  AND e.scope = $1 AND e.user_id = u.user_id` + lateralTimeWhere + `
	  AND e.kind = 'payment_failed'
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lf ON true
LEFT JOIN LATERAL (
	SELECT properties AS last_abandon_props
	FROM ` + s.events + ` e
	WHERE NOT u.has_payment_failed AND u.has_abandoned
	  AND e.scope = $1 AND e.user_id = u.user_id` + lateralTimeWhere + `
	  AND e.kind = 'checkout_abandoned'
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) la ON true
LEFT JOIN LATERAL (
	SELECT properties AS last_checkout_props
	FROM ` + s.events + ` e
	WHERE NOT u.has_payment_failed AND u.has_checkout_created
	  AND e.scope = $1 AND e.user_id = u.user_id` + lateralTimeWhere + `
	  AND e.kind = 'checkout_created'
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lck ON true
LEFT JOIN LATERAL (
	SELECT product_key
	FROM ` + s.events + ` e
	WHERE e.scope = $1 AND e.user_id = u.user_id` + lateralTimeWhere + `
	  AND e.kind IN (` + canonicalFunnelKindsSQL + `)
	  AND e.product_key <> ''
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lp ON true
LEFT JOIN LATERAL (
	SELECT country
	FROM ` + s.events + ` e
	WHERE e.scope = $1 AND e.user_id = u.user_id` + lateralTimeWhere + `
	  AND e.kind IN (` + canonicalFunnelKindsSQL + `)
	  AND e.country <> ''
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lc ON true
LEFT JOIN LATERAL (
	SELECT utm_source
	FROM ` + s.events + ` e
	WHERE e.scope = $1 AND e.user_id = u.user_id` + lateralTimeWhere + `
	  AND e.kind IN (` + canonicalFunnelKindsSQL + `)
	  AND e.utm_source <> ''
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) ls ON true
ORDER BY u.intent_count DESC, u.last_seen_at DESC, u.user_id ASC`

	rows, err := s.readPool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("journey: high-intent non-buyers: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (journey.NonBuyer, error) {
		var nb journey.NonBuyer
		err := row.Scan(
			&nb.UserID,
			&nb.HighestStep,
			&nb.DropoffReason,
			&nb.IntentCount,
			&nb.LastProductKey,
			&nb.LastCountry,
			&nb.LastSource,
			&nb.LastSeenAt,
		)
		if err == nil {
			nb.LastSeenAt = nb.LastSeenAt.UTC()
		}
		return nb, err
	})
	if err != nil {
		return nil, fmt.Errorf("journey: high-intent non-buyers scan: %w", err)
	}
	if out == nil {
		out = []journey.NonBuyer{}
	}
	return out, nil
}

// DropoffReasons classifies all non-paying actors in the window using purely
// passive, objective funnel telemetry and returns counts and shares ordered by
// Actors DESC, Reason ASC.
func (s *Store) DropoffReasons(ctx context.Context, p journey.DropoffParams) ([]journey.DropoffSummary, error) {
	scope, err := journey.ValidateScope(p.Scope)
	if err != nil {
		return nil, err
	}
	if !p.From.IsZero() && !p.To.IsZero() && !p.From.Before(p.To) {
		return nil, fmt.Errorf("%w: from must precede to", journey.ErrInvalid)
	}
	country, err := journey.NormalizeCountry(p.Country)
	if err != nil {
		return nil, err
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND kind IN (` + canonicalFunnelKindsSQL + `)`
	paidWhere := `scope=$1 AND kind='checkout_paid'`
	if !p.From.IsZero() {
		a := arg(p.From.UTC())
		where += ` AND occurred_at>=` + a
		paidWhere += ` AND occurred_at>=` + a
	}
	if !p.To.IsZero() {
		a := arg(p.To.UTC())
		where += ` AND occurred_at<` + a
		paidWhere += ` AND occurred_at<` + a
	}
	needSeparatePaidScan := false
	if country != "" {
		where += ` AND country=` + arg(country)
		needSeparatePaidScan = true
	}
	if src := strings.TrimSpace(p.Source); src != "" {
		where += ` AND utm_source=` + arg(src)
		needSeparatePaidScan = true
	}
	if pk := strings.TrimSpace(p.ProductKey); pk != "" {
		a := arg(pk)
		where += ` AND product_key=` + a
		paidWhere += ` AND product_key=` + a
	}

	const actorExpr = `CASE WHEN user_id IS NOT NULL THEN 'u:' || user_id::text ELSE 'v:' || encode(visitor_hash, 'hex') END`
	// Extract only the small scalar classification fields during the scan and
	// pick each actor's newest event per kind via DISTINCT ON so Postgres never
	// buffers full properties JSONB blobs in array_agg.
	filteredCTE := `filtered AS (
	SELECT
		` + actorExpr + ` AS actor,
		kind,
		occurred_at,
		id,
		CASE WHEN kind = 'payment_failed' THEN
			'payment_declined:' ||
			coalesce(nullif(lower(trim(coalesce(properties->>'decline_cause', properties->>'cause', ''))), ''), 'unknown') || ':' ||
			coalesce(nullif(lower(trim(coalesce(properties->>'decline_reason', properties->>'reason', properties->>'failure_code', ''))), ''), 'unknown')
		END AS fail_reason,
		CASE WHEN kind = 'checkout_abandoned' THEN
			coalesce(lower(trim(properties->>'opened')), '') <> 'false'
			AND coalesce(lower(trim(properties->>'stage')), '') <> 'not_opened'
			AND coalesce(lower(trim(properties->>'abandon_reason')), '') <> 'not_opened'
		END AS abandon_opened,
		CASE WHEN kind = 'checkout_created' THEN
			coalesce(lower(trim(properties->>'opened')), '') = 'true'
		END AS checkout_opened
	FROM ` + s.events + `
	WHERE ` + where + `
)`
	var paidCTE, paidFilter string
	if needSeparatePaidScan {
		paidCTE = `,
paid_actors AS (
	SELECT DISTINCT ` + actorExpr + ` AS actor
	FROM ` + s.events + `
	WHERE ` + paidWhere + `
)`
		paidFilter = `
	WHERE NOT EXISTS (SELECT 1 FROM paid_actors p WHERE p.actor = f.actor)`
	}
	query := `WITH ` + filteredCTE + paidCTE + `,
latest_per_kind AS (
	SELECT DISTINCT ON (f.actor, f.kind)
		f.actor,
		f.kind,
		f.fail_reason,
		f.abandon_opened,
		f.checkout_opened
	FROM filtered f` + paidFilter + `
	ORDER BY f.actor, f.kind, f.occurred_at DESC, f.id DESC
),
actors AS (
	SELECT
		actor,
		bool_or(kind = 'checkout_paid') AS has_paid,
		bool_or(kind = 'payment_failed') AS has_payment_failed,
		bool_or(kind = 'checkout_abandoned') AS has_abandoned,
		bool_or(kind = 'checkout_created') AS has_checkout_created,
		bool_or(kind = 'auth_completed') AS has_auth_completed,
		bool_or(kind = 'auth_started') AS has_auth_started,
		max(fail_reason) AS last_fail_reason,
		bool_or(abandon_opened) AS last_abandon_opened,
		bool_or(checkout_opened) AS last_checkout_opened
	FROM latest_per_kind
	GROUP BY actor
),
classified AS (
	SELECT CASE
		WHEN has_payment_failed THEN last_fail_reason
		WHEN (has_abandoned AND last_abandon_opened)
			OR (has_checkout_created AND last_checkout_opened) THEN
			'checkout_opened_not_submitted'
		WHEN has_checkout_created OR has_abandoned THEN
			'checkout_not_opened'
		WHEN has_auth_completed THEN
			'auth_to_checkout_drop'
		WHEN has_auth_started THEN
			'login_wall_drop'
		ELSE
			'pre_checkout_bounce'
	END AS reason
	FROM actors
	WHERE NOT has_paid
)
SELECT reason, count(*)::bigint AS actors
FROM classified
GROUP BY reason
ORDER BY actors DESC, reason ASC`

	rows, err := s.readPool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("journey: dropoff reasons: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (journey.DropoffSummary, error) {
		var d journey.DropoffSummary
		err := row.Scan(&d.Reason, &d.Actors)
		return d, err
	})
	if err != nil {
		return nil, fmt.Errorf("journey: dropoff reasons scan: %w", err)
	}
	var total int64
	for _, d := range out {
		total += d.Actors
	}
	if total > 0 {
		for i := range out {
			out[i].Share = float64(out[i].Actors) / float64(total)
		}
	}
	if out == nil {
		out = []journey.DropoffSummary{}
	}
	return out, nil
}

// Timeline returns a user's buying-funnel events from behavior_events in scope,
// ordered newest first (occurred_at DESC, id DESC).
func (s *Store) Timeline(ctx context.Context, p journey.TimelineParams) ([]journey.Event, error) {
	scope, err := journey.ValidateScope(p.Scope)
	if err != nil {
		return nil, err
	}
	uid, err := journey.ValidateUserID(p.UserID)
	if err != nil {
		return nil, err
	}
	if p.Limit < 0 || p.Limit > maxQueryLimit {
		return nil, fmt.Errorf("%w: limit must be 0-%d", journey.ErrInvalid, maxQueryLimit)
	}
	limit := p.Limit
	if limit == 0 {
		limit = defaultQueryLimit
	}

	rows, err := s.readPool.Query(ctx,
		`SELECT `+eventColumns+` FROM `+s.events+` WHERE scope=$1 AND user_id=$2 AND kind IN (`+canonicalFunnelKindsSQL+`) ORDER BY occurred_at DESC, id DESC LIMIT $3`,
		scope, uid, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("journey: timeline: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (journey.Event, error) {
		return scanEvent(row)
	})
	if err != nil {
		return nil, fmt.Errorf("journey: timeline scan: %w", err)
	}
	if out == nil {
		out = []journey.Event{}
	}
	return out, nil
}

// EraseUser defensively deletes any remaining legacy journey_visitor_links and
// journey_events rows for userID in scope if those legacy tables exist.
// Primary event and visitor-link erasure lives in behavior/postgres.Store.
func (s *Store) EraseUser(ctx context.Context, scope, userID string) error {
	scope, err := journey.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := journey.ValidateUserID(userID)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := s.eraseLegacyTx(ctx, tx, scope, uid)
		return err
	})
}

// EraseUserTx defensively deletes any remaining legacy journey_visitor_links
// and journey_events rows for userID in scope inside the host's account-erasure
// transaction if those legacy tables exist. Satisfies inbox.UserEraser.
func (s *Store) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", journey.ErrInvalid)
	}
	scope, err := journey.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := journey.ValidateUserID(userID)
	if err != nil {
		return err
	}
	_, err = s.eraseLegacyTx(ctx, tx, scope, uid)
	return err
}

func (s *Store) eraseLegacyTx(ctx context.Context, tx pgx.Tx, scope, uid string) ([]string, error) {
	var linksReg, eventsReg *string
	if err := tx.QueryRow(ctx, `SELECT to_regclass($1)::text, to_regclass($2)::text`, s.legacyLinks, s.legacyEvents).Scan(&linksReg, &eventsReg); err != nil {
		return nil, fmt.Errorf("journey: check legacy tables: %w", err)
	}
	var hashes []string
	if linksReg != nil {
		linkRows, err := tx.Query(ctx,
			`DELETE FROM `+s.legacyLinks+` WHERE scope=$1 AND user_id=$2 RETURNING visitor_hash`,
			scope, uid,
		)
		if err != nil {
			return nil, fmt.Errorf("journey: erase legacy visitor links: %w", err)
		}
		hashes, err = pgx.CollectRows(linkRows, pgx.RowTo[string])
		if err != nil {
			return nil, fmt.Errorf("journey: collect legacy erased visitor hashes: %w", err)
		}
	}
	if eventsReg != nil {
		if _, err := tx.Exec(ctx,
			`DELETE FROM `+s.legacyEvents+` WHERE scope=$1 AND user_id=$2`,
			scope, uid,
		); err != nil {
			return nil, fmt.Errorf("journey: erase legacy user data: %w", err)
		}
		if len(hashes) > 0 {
			if _, err := tx.Exec(ctx,
				`DELETE FROM `+s.legacyEvents+` WHERE scope=$1 AND visitor_hash = ANY($2::text[])`,
				scope, hashes,
			); err != nil {
				return nil, fmt.Errorf("journey: erase legacy visitor data: %w", err)
			}
		}
	}
	return hashes, nil
}
