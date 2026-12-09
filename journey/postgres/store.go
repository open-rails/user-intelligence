// Package postgres stores high-intent buying funnel events and anonymous
// visitor-to-user links on a host-owned PostgreSQL pool. Hosts migrate
// explicitly before use; this package never owns the host's pool.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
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
	pruneBatch        = 1000
	defaultPruneEvery = time.Hour
)

// Config binds a journey store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// Sink is an optional downstream mirror (e.g. ClickHouse). Postgres remains
	// primary; sink failures are logged and do not fail primary writes.
	Sink journey.Sink
	// UnlinkedRetain overrides the default 30-day retention for anonymous
	// unlinked events when RunPruner runs or Prune receives <= 0.
	UnlinkedRetain time.Duration
	// LinkedRetain overrides the default 180-day retention for user-linked
	// events when RunPruner runs or Prune receives <= 0.
	LinkedRetain time.Duration
	// Logger records background pruner and sink errors; nil uses slog.Default().
	Logger *slog.Logger
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Store persists and queries journey funnel events across scopes in one schema.
type Store struct {
	pool           *pgxpool.Pool
	events         string
	links          string
	funnels        string
	sink           journey.Sink
	unlinkedRetain time.Duration
	linkedRetain   time.Duration
	log            *slog.Logger
	now            func() time.Time
}

// Compile-time check that *Store satisfies journey.Recorder.
var _ journey.Recorder = (*Store)(nil)

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: PostgreSQL pool is required", journey.ErrInvalid)
	}
	schema, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	unlinked := cfg.UnlinkedRetain
	if unlinked <= 0 {
		unlinked = journey.DefaultUnlinkedRetain
	}
	linked := cfg.LinkedRetain
	if linked <= 0 {
		linked = journey.DefaultLinkedRetain
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Store{
		pool:           pool,
		events:         schema + `.journey_events`,
		links:          schema + `.journey_visitor_links`,
		funnels:        schema + `.journey_funnels`,
		sink:           cfg.Sink,
		unlinkedRetain: unlinked,
		linkedRetain:   linked,
		log:            log,
		now:            now,
	}, nil
}

const eventColumns = `id::text,scope,occurred_at,kind,coalesce(user_id::text,''),coalesce(visitor_hash,''),coalesce(external_id,''),signed_in,country,device_class,path,product_key,checkout_session_id,utm_source,utm_medium,utm_campaign,referrer,affiliate,properties`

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

// Record validates and persists one journey event. If ExternalID is set and
// already exists in the same scope, Record is a clean no-op and returns the
// existing event without invoking the optional Sink.
func (s *Store) Record(ctx context.Context, in journey.EventInput) (journey.Event, error) {
	ev, err := journey.Validate(in)
	if err != nil {
		return journey.Event{}, err
	}
	occurredAt := ev.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = s.now().UTC().Truncate(time.Microsecond)
	}
	var userID, visitorHash, externalID any
	if ev.UserID != "" {
		userID = ev.UserID
	}
	if ev.VisitorHash != "" {
		visitorHash = ev.VisitorHash
	}
	if ev.ExternalID != "" {
		externalID = ev.ExternalID
	}
	propsJSON := []byte("{}")
	if len(ev.Properties) > 0 {
		propsJSON, err = json.Marshal(ev.Properties)
		if err != nil {
			return journey.Event{}, fmt.Errorf("%w: marshal properties: %w", journey.ErrInvalid, err)
		}
	}

	userExpr := `$4::uuid`
	if ev.UserID == "" && ev.SignedIn && ev.VisitorHash != "" {
		// Only resolve an existing visitor link when the caller asserted a
		// signed-in session (browser POST /events always sends SignedIn=false
		// when unauthenticated, preventing unauthenticated timeline poisoning).
		userExpr = `coalesce($4::uuid, (SELECT user_id FROM ` + s.links + ` WHERE scope=$1 AND visitor_hash=$5))`
	}
	query := `INSERT INTO ` + s.events + ` (
	scope,occurred_at,kind,user_id,visitor_hash,external_id,signed_in,country,device_class,
	path,product_key,checkout_session_id,utm_source,utm_medium,utm_campaign,referrer,affiliate,properties
) VALUES (
	$1,$2,$3,
	` + userExpr + `,
	$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18::jsonb
)`
	if ev.ExternalID != "" {
		query += ` ON CONFLICT (scope, external_id) WHERE external_id IS NOT NULL DO NOTHING`
	}
	query += ` RETURNING ` + eventColumns

	stored, err := scanEvent(s.pool.QueryRow(ctx, query,
		ev.Scope, occurredAt, ev.Kind, userID, visitorHash, externalID,
		ev.SignedIn, ev.Country, ev.DeviceClass,
		ev.Path, ev.ProductKey, ev.CheckoutSessionID,
		ev.Attribution.Source, ev.Attribution.Medium, ev.Attribution.Campaign, ev.Attribution.Referrer, ev.Attribution.Affiliate,
		propsJSON,
	))
	if ev.ExternalID != "" && errors.Is(err, pgx.ErrNoRows) {
		existing, selErr := scanEvent(s.pool.QueryRow(ctx,
			`SELECT `+eventColumns+` FROM `+s.events+` WHERE scope=$1 AND external_id=$2`,
			ev.Scope, ev.ExternalID,
		))
		if selErr != nil {
			return journey.Event{}, fmt.Errorf("journey: load existing external_id: %w", selErr)
		}
		return existing, nil
	}
	if err != nil {
		return journey.Event{}, fmt.Errorf("journey: record event: %w", err)
	}
	if s.sink != nil {
		if sinkErr := s.sink.Write(ctx, []journey.Event{stored}); sinkErr != nil {
			s.log.WarnContext(ctx, "journey: mirror sink write failed", "scope", stored.Scope, "event_id", stored.ID, "error", sinkErr)
		}
	}
	return stored, nil
}

// IngestBillingEvent persists one server-side billing event (checkout_created,
// checkout_abandoned, checkout_paid, or payment_failed). Duplicate ExternalID
// values in the same scope are a clean idempotent no-op.
func (s *Store) IngestBillingEvent(ctx context.Context, in journey.EventInput) (journey.Event, error) {
	if !in.Kind.IsBilling() {
		return journey.Event{}, fmt.Errorf("%w: billing event kind required, got %q", journey.ErrInvalid, in.Kind)
	}
	return s.Record(ctx, in)
}

// Identify atomically links an anonymous first-party visitorToken to userID in
// scope (first-link-wins via ON CONFLICT DO NOTHING so shared devices never
// overwrite an existing link) and backfills user_id on unlinked events from the
// trailing 30 days. It returns the number of backfilled events.
func (s *Store) Identify(ctx context.Context, scope, visitorToken, userID string) (int64, error) {
	scope, err := journey.ValidateScope(scope)
	if err != nil {
		return 0, err
	}
	token, err := journey.ValidateVisitorToken(visitorToken)
	if err != nil {
		return 0, err
	}
	uid, err := journey.ValidateUserID(userID)
	if err != nil {
		return 0, err
	}
	visitorHash := journey.HashVisitor(scope, token)
	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-journey.IdentifyBackfillWindow)

	var backfilled int64
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var linkedUserID string
		err := tx.QueryRow(ctx,
			`SELECT user_id::text FROM `+s.links+` WHERE scope=$1 AND visitor_hash=$2`,
			scope, visitorHash,
		).Scan(&linkedUserID)
		if errors.Is(err, pgx.ErrNoRows) {
			var linkCount int
			if err := tx.QueryRow(ctx,
				`SELECT count(*) FROM `+s.links+` WHERE scope=$1 AND user_id=$2`,
				scope, uid,
			).Scan(&linkCount); err != nil {
				return err
			}
			if linkCount >= journey.MaxVisitorLinksPerUser {
				return fmt.Errorf("%w: visitor link limit reached", journey.ErrInvalid)
			}
			err = tx.QueryRow(ctx,
				`INSERT INTO `+s.links+` (scope,visitor_hash,user_id,linked_at) VALUES ($1,$2,$3,$4)
ON CONFLICT (scope, visitor_hash) DO NOTHING RETURNING user_id::text`,
				scope, visitorHash, uid, now,
			).Scan(&linkedUserID)
			if errors.Is(err, pgx.ErrNoRows) {
				if selErr := tx.QueryRow(ctx,
					`SELECT user_id::text FROM `+s.links+` WHERE scope=$1 AND visitor_hash=$2`,
					scope, visitorHash,
				).Scan(&linkedUserID); selErr != nil {
					return selErr
				}
			} else if err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		// Already linked to another user: never steal the link or events.
		if linkedUserID != uid {
			return nil
		}

		tag, err := tx.Exec(ctx,
			`UPDATE `+s.events+`
SET user_id = $3
WHERE scope = $1
  AND visitor_hash = $2
  AND user_id IS NULL
  AND occurred_at >= $4`,
			scope, visitorHash, uid, cutoff,
		)
		if err != nil {
			return err
		}
		backfilled = tag.RowsAffected()
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("journey: identify: %w", err)
	}
	return backfilled, nil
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

	const actorExpr = `CASE WHEN user_id IS NOT NULL THEN 'u:' || user_id::text ELSE 'v:' || visitor_hash END`
	counts := make(map[journey.EventKind]int64, len(journey.FunnelSteps))
	var res journey.FunnelResult

	if grain == "" {
		rows, err := s.pool.Query(ctx,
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
	rows, err := s.pool.Query(ctx,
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
// least MinIntentEvents without a checkout_paid event in the window, ordered
// by intent_count DESC, last_seen_at DESC.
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
	where := `scope=$1 AND user_id IS NOT NULL`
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
	  AND e.product_key <> ''
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lp ON true
LEFT JOIN LATERAL (
	SELECT country
	FROM ` + s.events + ` e
	WHERE e.scope = $1 AND e.user_id = u.user_id` + lateralTimeWhere + `
	  AND e.country <> ''
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lc ON true
LEFT JOIN LATERAL (
	SELECT utm_source
	FROM ` + s.events + ` e
	WHERE e.scope = $1 AND e.user_id = u.user_id` + lateralTimeWhere + `
	  AND e.utm_source <> ''
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) ls ON true
ORDER BY u.intent_count DESC, u.last_seen_at DESC, u.user_id ASC`

	rows, err := s.pool.Query(ctx, query, args...)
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
	where := `scope=$1`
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

	const actorExpr = `CASE WHEN user_id IS NOT NULL THEN 'u:' || user_id::text ELSE 'v:' || visitor_hash END`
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

	rows, err := s.pool.Query(ctx, query, args...)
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

// Timeline returns a user's journey events in scope, ordered newest first
// (occurred_at DESC, id DESC).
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

	rows, err := s.pool.Query(ctx,
		`SELECT `+eventColumns+` FROM `+s.events+` WHERE scope=$1 AND user_id=$2 ORDER BY occurred_at DESC, id DESC LIMIT $3`,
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

// Prune deletes expired unlinked events (older than unlinkedRetain, default 30d)
// and expired linked events (older than linkedRetain, default 180d) across all
// scopes in bounded batches, returning the total number of deleted event rows.
// Stale orphaned visitor links older than linkedRetain are also cleaned up.
func (s *Store) Prune(ctx context.Context, now time.Time, unlinkedRetain, linkedRetain time.Duration) (int64, error) {
	if now.IsZero() {
		now = s.now().UTC()
	} else {
		now = now.UTC()
	}
	if unlinkedRetain <= 0 {
		unlinkedRetain = s.unlinkedRetain
	}
	if linkedRetain <= 0 {
		linkedRetain = s.linkedRetain
	}

	unlinkedCutoff := now.Add(-unlinkedRetain)
	linkedCutoff := now.Add(-linkedRetain)

	var deleted int64
	n, err := s.pruneEvents(ctx, `user_id IS NULL AND occurred_at < $1`, unlinkedCutoff)
	if err != nil {
		return deleted, fmt.Errorf("journey: prune unlinked events: %w", err)
	}
	deleted += n

	n, err = s.pruneEvents(ctx, `user_id IS NOT NULL AND occurred_at < $1`, linkedCutoff)
	if err != nil {
		return deleted, fmt.Errorf("journey: prune linked events: %w", err)
	}
	deleted += n

	// Sweep stale visitor links that no longer have any events.
	for {
		tag, err := s.pool.Exec(ctx,
			`DELETE FROM `+s.links+`
WHERE (scope, visitor_hash) IN (
	SELECT l.scope, l.visitor_hash
	FROM `+s.links+` l
	WHERE l.linked_at < $1
	  AND NOT EXISTS (
		SELECT 1 FROM `+s.events+` e
		WHERE e.scope = l.scope AND e.visitor_hash = l.visitor_hash
	  )
	ORDER BY l.linked_at
	LIMIT $2
	FOR UPDATE OF l SKIP LOCKED
)`,
			linkedCutoff, pruneBatch,
		)
		if err != nil {
			return deleted, fmt.Errorf("journey: prune visitor links: %w", err)
		}
		if tag.RowsAffected() < pruneBatch {
			break
		}
	}

	return deleted, nil
}

func (s *Store) pruneEvents(ctx context.Context, cond string, cutoff time.Time) (int64, error) {
	var total int64
	for {
		tag, err := s.pool.Exec(ctx,
			`DELETE FROM `+s.events+`
WHERE (scope, id) IN (
	SELECT scope, id FROM `+s.events+`
	WHERE `+cond+`
	ORDER BY occurred_at
	LIMIT $2
	FOR UPDATE SKIP LOCKED
)`,
			cutoff, pruneBatch,
		)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < pruneBatch {
			break
		}
	}
	return total, nil
}

// RunPruner runs Prune immediately and then on every interval (default 1h)
// until ctx is cancelled, returning ctx.Err().
func (s *Store) RunPruner(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = defaultPruneEvery
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		if n, err := s.Prune(ctx, s.now().UTC(), s.unlinkedRetain, s.linkedRetain); err != nil {
			if ctx.Err() == nil {
				s.log.ErrorContext(ctx, "journey: prune failed", "error", err)
			}
		} else if n > 0 {
			s.log.InfoContext(ctx, "journey: pruned expired events", "count", n)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// EraseUser atomically deletes all visitor links and journey events (including
// older unlinked events matching any deleted visitor_hash) for userID in scope
// in a new transaction, and erases downstream mirror data if Sink implements
// journey.ErasableSink.
func (s *Store) EraseUser(ctx context.Context, scope, userID string) error {
	scope, err := journey.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := journey.ValidateUserID(userID)
	if err != nil {
		return err
	}
	if err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := s.eraseUserTx(ctx, tx, scope, uid)
		return err
	}); err != nil {
		return err
	}
	return s.eraseSink(ctx, scope, uid)
}

// EraseUserTx atomically deletes all visitor links and journey events (both
// linked events and any remaining unlinked events sharing the user's deleted
// visitor hashes) for userID in scope inside the host's account-erasure
// transaction. If the configured Sink implements journey.ErasableSink, it is
// also invoked.
func (s *Store) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	_, err := s.EraseUserReturningHashesTx(ctx, tx, scope, userID)
	return err
}

// EraseUserReturningHashesTx performs EraseUserTx and returns the deleted
// 64-char hex visitor hashes so cross-subsystem GDPR erasure can also purge
// anonymous pre-login poll votes in the same transaction.
func (s *Store) EraseUserReturningHashesTx(ctx context.Context, tx pgx.Tx, scope, userID string) ([]string, error) {
	if tx == nil {
		return nil, fmt.Errorf("%w: transaction required", journey.ErrInvalid)
	}
	scope, err := journey.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	uid, err := journey.ValidateUserID(userID)
	if err != nil {
		return nil, err
	}
	hashes, err := s.eraseUserTx(ctx, tx, scope, uid)
	if err != nil {
		return nil, err
	}
	if err := s.eraseSink(ctx, scope, uid); err != nil {
		return nil, err
	}
	return hashes, nil
}

func (s *Store) eraseUserTx(ctx context.Context, tx pgx.Tx, scope, uid string) ([]string, error) {
	linkRows, err := tx.Query(ctx,
		`DELETE FROM `+s.links+` WHERE scope=$1 AND user_id=$2 RETURNING visitor_hash`,
		scope, uid,
	)
	if err != nil {
		return nil, fmt.Errorf("journey: erase visitor links: %w", err)
	}
	hashes, err := pgx.CollectRows(linkRows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("journey: collect erased visitor hashes: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM `+s.events+` WHERE scope=$1 AND user_id=$2`,
		scope, uid,
	); err != nil {
		return nil, fmt.Errorf("journey: erase user data: %w", err)
	}
	if len(hashes) > 0 {
		if _, err := tx.Exec(ctx,
			`DELETE FROM `+s.events+` WHERE scope=$1 AND visitor_hash = ANY($2::text[])`,
			scope, hashes,
		); err != nil {
			return nil, fmt.Errorf("journey: erase visitor data: %w", err)
		}
	}
	return hashes, nil
}

func (s *Store) eraseSink(ctx context.Context, scope, uid string) error {
	if es, ok := s.sink.(journey.ErasableSink); ok {
		if err := es.EraseUser(ctx, scope, uid); err != nil {
			return fmt.Errorf("journey: erase sink: %w", err)
		}
	}
	return nil
}
