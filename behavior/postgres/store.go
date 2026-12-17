// Package postgres stores unified behavioral events and anonymous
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

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	"golang.org/x/sync/errgroup"
)

const defaultPruneEvery = time.Hour

// Config binds a behavior store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// ReadPool optionally routes pure read-only queries to a read replica.
	// Nil falls back to the primary pool passed to New.
	ReadPool *pgxpool.Pool
	// UnlinkedRetain overrides the default 30-day retention for anonymous
	// unlinked events when RunPruner runs or Prune receives <= 0.
	UnlinkedRetain time.Duration
	// LinkedRetain overrides the default 180-day retention for user-linked
	// events when RunPruner runs or Prune receives <= 0.
	LinkedRetain time.Duration
	// SkipEventBackfill, when true, skips the trailing-30d UPDATE on
	// behavior_events inside Identify (used when ClickHouse owns event storage
	// and stitches anonymous visitor links asynchronously).
	SkipEventBackfill bool
	// Logger records background pruner errors; nil uses slog.Default().
	Logger *slog.Logger
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Compile-time check that *Store implements behavior.AnalyticsStore.
var _ behavior.AnalyticsStore = (*Store)(nil)

// Store persists and queries behavioral events across scopes in one PostgreSQL schema.
type Store struct {
	pool              *pgxpool.Pool
	readPool          *pgxpool.Pool
	events            string
	links             string
	eventSchemas      string
	readingState      string
	readingStateSeq   string
	unlinkedRetain    time.Duration
	linkedRetain      time.Duration
	skipEventBackfill bool
	log               *slog.Logger
	now               func() time.Time
}

// Compile-time checks that *Store satisfies behavior.Recorder, behavior.Store,
// and activity.ReadingStateStore.
var (
	_ behavior.Recorder          = (*Store)(nil)
	_ behavior.Store             = (*Store)(nil)
	_ activity.ReadingStateStore = (*Store)(nil)
)

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: PostgreSQL pool is required", behavior.ErrInvalid)
	}
	schema, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	unlinked := cfg.UnlinkedRetain
	if unlinked <= 0 {
		unlinked = behavior.DefaultUnlinkedRetain
	}
	linked := cfg.LinkedRetain
	if linked <= 0 {
		linked = behavior.DefaultLinkedRetain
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
		pool:            pool,
		readPool:        readPool,
		events:          schema + `.behavior_events`,
		links:           schema + `.behavior_visitor_links`,
		eventSchemas:    schema + `.behavior_event_schemas`,
		readingState:    schema + `.reading_state`,
		readingStateSeq: schema + `.reading_state_change_seq`,
		unlinkedRetain:    unlinked,
		linkedRetain:      linked,
		skipEventBackfill: cfg.SkipEventBackfill,
		log:               log,
		now:               now,
	}, nil
}

const eventColumns = `id::text,scope,occurred_at,kind,coalesce(user_id::text,''),visitor_hash,subject_system,subject_type,subject_id,surface,value,coalesce(value_currency,''),coalesce(idempotency_key,''),coalesce(request_id,''),position,result_count,signed_in,country,device_class,path,product_key,checkout_session_id,utm_source,utm_medium,utm_campaign,referrer,affiliate,properties`

func scanEvent(row pgx.Row) (behavior.Event, error) {
	var ev behavior.Event
	var subSys, subType, subID *string
	var propsRaw []byte
	err := row.Scan(
		&ev.ID,
		&ev.Scope,
		&ev.OccurredAt,
		&ev.Event,
		&ev.UserID,
		&ev.VisitorHash,
		&subSys,
		&subType,
		&subID,
		&ev.Surface,
		&ev.Value,
		&ev.ValueCurrency,
		&ev.IdempotencyKey,
		&ev.RequestID,
		&ev.Position,
		&ev.ResultCount,
		&ev.SignedIn,
		&ev.Country,
		&ev.DeviceClass,
		&ev.Path,
		&ev.ProductKey,
		&ev.CheckoutSessionID,
		&ev.UTMSource,
		&ev.UTMMedium,
		&ev.UTMCampaign,
		&ev.Referrer,
		&ev.Affiliate,
		&propsRaw,
	)
	if err != nil {
		return behavior.Event{}, err
	}
	ev.OccurredAt = ev.OccurredAt.UTC()
	if subSys != nil && subType != nil && subID != nil {
		ev.Subject = &behavior.Subject{System: *subSys, Type: *subType, ID: *subID}
		if *subSys == behavior.DefaultSubjectSystem && *subType == behavior.DefaultSubjectType {
			ev.ItemID = *subID
		}
	}
	if len(propsRaw) > 0 {
		var m map[string]any
		if err := json.Unmarshal(propsRaw, &m); err != nil {
			return behavior.Event{}, err
		}
		if len(m) > 0 {
			ev.Properties = m
		}
	}
	return ev, nil
}

func (s *Store) insertSQL(skipLinkResolve, hasIdempotencyKey bool) string {
	userExpr := `coalesce($4::uuid, (SELECT user_id FROM ` + s.links + ` WHERE scope=$1 AND visitor_hash=$5::bytea))`
	if skipLinkResolve {
		userExpr = `$4::uuid`
	}
	q := `INSERT INTO ` + s.events + ` (
	scope,occurred_at,kind,user_id,visitor_hash,subject_system,subject_type,subject_id,surface,value,
	value_currency,idempotency_key,request_id,position,result_count,
	signed_in,country,device_class,path,product_key,checkout_session_id,
	utm_source,utm_medium,utm_campaign,referrer,affiliate,properties
) VALUES (
	$1,$2,$3,` + userExpr + `,$5::bytea,$6,$7,$8,$9,$10,
	$11,$12,$13,$14,$15,
	$16,$17,$18,$19,$20,$21,
	$22,$23,$24,$25,$26,$27::jsonb
)`
	if hasIdempotencyKey {
		q += ` ON CONFLICT (scope, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING`
	}
	return q + ` RETURNING ` + eventColumns
}

func prepareEventArgs(ev behavior.Event, defaultNow time.Time) ([]any, error) {
	occurredAt := ev.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = defaultNow
	}
	var userID, visitorHash, subSys, subType, subID, val, valCurrency, idemKey, reqID, pos, resCount any
	if ev.UserID != "" {
		userID = ev.UserID
	}
	if len(ev.VisitorHash) > 0 {
		visitorHash = ev.VisitorHash
	}
	if ev.Subject != nil {
		subSys, subType, subID = ev.Subject.System, ev.Subject.Type, ev.Subject.ID
	}
	if ev.Value != nil {
		val = *ev.Value
	}
	if ev.ValueCurrency != "" {
		valCurrency = ev.ValueCurrency
	}
	if ev.IdempotencyKey != "" {
		idemKey = ev.IdempotencyKey
	}
	if ev.RequestID != "" {
		reqID = ev.RequestID
	}
	if ev.Position != nil {
		pos = *ev.Position
	}
	if ev.ResultCount != nil {
		resCount = *ev.ResultCount
	}
	propsJSON := []byte("{}")
	if len(ev.Properties) > 0 {
		var err error
		propsJSON, err = json.Marshal(ev.Properties)
		if err != nil {
			return nil, fmt.Errorf("%w: marshal properties: %w", behavior.ErrInvalid, err)
		}
	}
	return []any{
		ev.Scope, occurredAt, string(ev.Event), userID, visitorHash,
		subSys, subType, subID, ev.Surface, val,
		valCurrency, idemKey, reqID, pos, resCount,
		ev.SignedIn, ev.Country, ev.DeviceClass, ev.Path, ev.ProductKey, ev.CheckoutSessionID,
		ev.UTMSource, ev.UTMMedium, ev.UTMCampaign, ev.Referrer, ev.Affiliate, propsJSON,
	}, nil
}

// Record validates and persists one behavioral event. When UserID is empty,
// VisitorHash was previously linked via Identify, and SkipVisitorLinkResolve is
// false, user_id is populated automatically. When IdempotencyKey already exists
// in the same scope, Record is an idempotent no-op and returns the existing event.
func (s *Store) Record(ctx context.Context, in behavior.EventInput) (behavior.Event, error) {
	ev, err := behavior.Validate(in)
	if err != nil {
		return behavior.Event{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)
	args, err := prepareEventArgs(ev, now)
	if err != nil {
		return behavior.Event{}, err
	}
	query := s.insertSQL(in.SkipVisitorLinkResolve, ev.IdempotencyKey != "")
	stored, err := scanEvent(s.pool.QueryRow(ctx, query, args...))
	if ev.IdempotencyKey != "" && errors.Is(err, pgx.ErrNoRows) {
		existing, selErr := scanEvent(s.pool.QueryRow(ctx,
			`SELECT `+eventColumns+` FROM `+s.events+` WHERE scope=$1 AND idempotency_key=$2`,
			ev.Scope, ev.IdempotencyKey,
		))
		if selErr != nil {
			return behavior.Event{}, fmt.Errorf("behavior: load existing idempotency_key: %w", selErr)
		}
		return existing, nil
	}
	if err != nil {
		return behavior.Event{}, fmt.Errorf("behavior: record event: %w", err)
	}
	return stored, nil
}

// RecordBatch validates every event upfront and persists up to
// behavior.MaxBatchSize events atomically in a single transaction, preserving
// input order. Events whose IdempotencyKey already exists in scope (either
// previously or earlier in the same batch) resolve cleanly to the existing row.
func (s *Store) RecordBatch(ctx context.Context, inputs []behavior.EventInput) ([]behavior.Event, error) {
	if len(inputs) == 0 {
		return []behavior.Event{}, nil
	}
	if len(inputs) > behavior.MaxBatchSize {
		return nil, fmt.Errorf("%w: batch exceeds %d events", behavior.ErrInvalid, behavior.MaxBatchSize)
	}
	now := s.now().UTC().Truncate(time.Microsecond)
	validated := make([]behavior.Event, len(inputs))
	argSets := make([][]any, len(inputs))
	for i, in := range inputs {
		ev, err := behavior.Validate(in)
		if err != nil {
			return nil, fmt.Errorf("event %d: %w", i, err)
		}
		args, err := prepareEventArgs(ev, now)
		if err != nil {
			return nil, fmt.Errorf("event %d: %w", i, err)
		}
		validated[i] = ev
		argSets[i] = args
	}

	out := make([]behavior.Event, len(inputs))
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for i, args := range argSets {
			query := s.insertSQL(inputs[i].SkipVisitorLinkResolve, validated[i].IdempotencyKey != "")
			batch.Queue(query, args...)
		}
		br := tx.SendBatch(ctx, batch)
		var conflicts []int
		for i := range argSets {
			stored, err := scanEvent(br.QueryRow())
			if validated[i].IdempotencyKey != "" && errors.Is(err, pgx.ErrNoRows) {
				conflicts = append(conflicts, i)
				continue
			}
			if err != nil {
				_ = br.Close()
				return fmt.Errorf("behavior: record batch event %d: %w", i, err)
			}
			out[i] = stored
		}
		if err := br.Close(); err != nil {
			return fmt.Errorf("behavior: close batch: %w", err)
		}

		if len(conflicts) > 0 {
			selBatch := &pgx.Batch{}
			selQuery := `SELECT ` + eventColumns + ` FROM ` + s.events + ` WHERE scope=$1 AND idempotency_key=$2`
			for _, idx := range conflicts {
				selBatch.Queue(selQuery, validated[idx].Scope, validated[idx].IdempotencyKey)
			}
			sbr := tx.SendBatch(ctx, selBatch)
			for _, idx := range conflicts {
				existing, err := scanEvent(sbr.QueryRow())
				if err != nil {
					_ = sbr.Close()
					return fmt.Errorf("behavior: load existing batch event %d: %w", idx, err)
				}
				out[idx] = existing
			}
			if err := sbr.Close(); err != nil {
				return fmt.Errorf("behavior: close batch select: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Identify atomically links an anonymous high-entropy visitorToken to userID in
// scope (first-link-wins via ON CONFLICT DO NOTHING so shared devices never
// steal an existing link, capped at behavior.MaxVisitorLinksPerUser per user)
// and backfills user_id on unlinked events within the trailing 30 days (skipped
// when Config.SkipEventBackfill is true). Runs in a single atomic SQL CTE
// round-trip.
func (s *Store) Identify(ctx context.Context, scope, userID, visitorToken string) (int64, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return 0, err
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return 0, err
	}
	token, err := behavior.ValidateVisitorToken(visitorToken)
	if err != nil {
		return 0, err
	}
	visitorHash := behavior.HashVisitor(scope, token)
	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-behavior.IdentifyBackfillWindow)

	var (
		existingUser  *string
		insertedUser  *string
		existingCount int
		backfilled    int64
	)
	if err := s.pool.QueryRow(ctx,
		`WITH existing AS (
	SELECT user_id
	FROM `+s.links+`
	WHERE scope = $1 AND visitor_hash = $2
),
link_count AS (
	SELECT count(*)::int AS cnt
	FROM `+s.links+`
	WHERE scope = $1 AND user_id = $3
	  AND NOT EXISTS (SELECT 1 FROM existing)
),
ins AS (
	INSERT INTO `+s.links+` (scope, visitor_hash, user_id, linked_at)
	SELECT $1, $2, $3, $4
	WHERE NOT EXISTS (SELECT 1 FROM existing)
	  AND (SELECT cnt FROM link_count) < $5
	ON CONFLICT (scope, visitor_hash) DO NOTHING
	RETURNING user_id
),
backfill AS (
	UPDATE `+s.events+`
	SET user_id = $3
	WHERE NOT $7::boolean
	  AND scope = $1
	  AND visitor_hash = $2
	  AND user_id IS NULL
	  AND occurred_at >= $6
	  AND (EXISTS (SELECT 1 FROM ins) OR EXISTS (SELECT 1 FROM existing WHERE user_id = $3))
	RETURNING 1
)
SELECT
	(SELECT user_id::text FROM existing),
	(SELECT user_id::text FROM ins),
	(SELECT cnt FROM link_count),
	(SELECT count(*)::bigint FROM backfill)`,
		scope, visitorHash, uid, now, behavior.MaxVisitorLinksPerUser, cutoff, s.skipEventBackfill,
	).Scan(&existingUser, &insertedUser, &existingCount, &backfilled); err != nil {
		return 0, fmt.Errorf("behavior: identify: %w", err)
	}
	if existingUser == nil && insertedUser == nil && existingCount >= behavior.MaxVisitorLinksPerUser {
		return 0, fmt.Errorf("behavior: identify: %w: visitor link limit reached", behavior.ErrInvalid)
	}
	return backfilled, nil
}

// ListVisitorLinks returns anonymous-to-account visitor links for scope
// (optionally filtered to links created at or after since) mapped to
// deterministic activity.Link subject UUIDs so ClickHouse daily rollups can
// stitch anonymous activity rows to signed-in accounts.
func (s *Store) ListVisitorLinks(ctx context.Context, scope string, since time.Time) ([]activity.Link, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	query := `SELECT visitor_hash, user_id::text FROM ` + s.links + ` WHERE scope=$1`
	args := []any{scope}
	if !since.IsZero() {
		query += ` AND linked_at >= $2`
		args = append(args, since.UTC())
	}
	query += ` ORDER BY linked_at ASC`
	rows, err := s.readPool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("behavior: list visitor links: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (activity.Link, error) {
		var hash []byte
		var userID string
		if err := row.Scan(&hash, &userID); err != nil {
			return activity.Link{}, err
		}
		return activity.Link{
			Anonymous: activity.SubjectUUID(scope, "", hash),
			Account:   activity.SubjectUUID(scope, userID, nil),
		}, nil
	})
	if err != nil {
		return nil, fmt.Errorf("behavior: list visitor links scan: %w", err)
	}
	if out == nil {
		out = []activity.Link{}
	}
	return out, nil
}

// ListVisitorLinksByUser returns anonymous-to-account visitor links for one
// signed-in user in scope using behavior_visitor_links_user_idx (scope, user_id).
func (s *Store) ListVisitorLinksByUser(ctx context.Context, scope, userID string) ([]activity.Link, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	uid, err := uuid.Parse(strings.TrimSpace(userID))
	if err != nil || uid == uuid.Nil {
		return []activity.Link{}, nil
	}
	rows, err := s.readPool.Query(ctx,
		`SELECT visitor_hash, user_id::text FROM `+s.links+` WHERE scope=$1 AND user_id=$2::uuid ORDER BY linked_at ASC`,
		scope, uid)
	if err != nil {
		return nil, fmt.Errorf("behavior: list visitor links by user: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (activity.Link, error) {
		var hash []byte
		var linkedUserID string
		if err := row.Scan(&hash, &linkedUserID); err != nil {
			return activity.Link{}, err
		}
		return activity.Link{
			Anonymous: activity.SubjectUUID(scope, "", hash),
			Account:   activity.SubjectUUID(scope, linkedUserID, nil),
		}, nil
	})
	if err != nil {
		return nil, fmt.Errorf("behavior: list visitor links by user scan: %w", err)
	}
	if out == nil {
		out = []activity.Link{}
	}
	return out, nil
}

func buildListFilters(opts behavior.ListOptions, arg func(any) string) (string, error) {
	if !opts.Since.IsZero() && !opts.Before.IsZero() && !opts.Since.Before(opts.Before) {
		return "", fmt.Errorf("%w: since must precede before", behavior.ErrInvalid)
	}
	var where string
	if len(opts.Kinds) > 0 {
		kinds := make([]string, len(opts.Kinds))
		for i, k := range opts.Kinds {
			vk, err := behavior.ValidateKind(k)
			if err != nil {
				return "", err
			}
			kinds[i] = string(vk)
		}
		where += ` AND kind = ANY(` + arg(kinds) + `::text[])`
	}
	if sys := strings.TrimSpace(opts.SubjectSystem); sys != "" {
		if !behavior.ValidKey(sys) {
			return "", fmt.Errorf("%w: invalid subject_system %q", behavior.ErrInvalid, sys)
		}
		where += ` AND subject_system=` + arg(sys)
	}
	if typ := strings.TrimSpace(opts.SubjectType); typ != "" {
		if !behavior.ValidKey(typ) {
			return "", fmt.Errorf("%w: invalid subject_type %q", behavior.ErrInvalid, typ)
		}
		where += ` AND subject_type=` + arg(typ)
	}
	if opts.Surface != "" {
		surf, err := behavior.ValidateSurface(opts.Surface)
		if err != nil {
			return "", err
		}
		if surf != "" {
			where += ` AND surface=` + arg(surf)
		}
	}
	if !opts.Since.IsZero() {
		where += ` AND occurred_at>=` + arg(opts.Since.UTC())
	}
	if !opts.Before.IsZero() {
		where += ` AND occurred_at<` + arg(opts.Before.UTC())
	}
	return where, nil
}

// ListByUser returns a user's behavioral events in scope ordered newest first
// (occurred_at DESC, id DESC) for Site-LLM user memory and recommender input.
func (s *Store) ListByUser(ctx context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return nil, err
	}
	if opts.Limit < 0 || opts.Limit > behavior.MaxListLimit {
		return nil, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxListLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultListLimit
	}

	args := []any{scope, uid}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	extra, err := buildListFilters(opts, arg)
	if err != nil {
		return nil, err
	}
	where := `scope=$1 AND user_id=$2` + extra

	rows, err := s.readPool.Query(ctx,
		`SELECT `+eventColumns+` FROM `+s.events+` WHERE `+where+` ORDER BY occurred_at DESC, id DESC LIMIT `+arg(limit),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("behavior: list by user: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (behavior.Event, error) {
		return scanEvent(row)
	})
	if err != nil {
		return nil, fmt.Errorf("behavior: list by user scan: %w", err)
	}
	if out == nil {
		out = []behavior.Event{}
	}
	return out, nil
}

// ListByVisitor returns a visitor's behavioral events in scope (matched by
// scope-salted SHA-256 of visitorToken) ordered newest first.
func (s *Store) ListByVisitor(ctx context.Context, scope, visitorToken string, opts behavior.ListOptions) ([]behavior.Event, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	tok, err := behavior.ValidateVisitorToken(visitorToken)
	if err != nil {
		return nil, err
	}
	if opts.Limit < 0 || opts.Limit > behavior.MaxListLimit {
		return nil, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxListLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultListLimit
	}
	visitorHash := behavior.HashVisitor(scope, tok)

	args := []any{scope, visitorHash}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	extra, err := buildListFilters(opts, arg)
	if err != nil {
		return nil, err
	}
	where := `scope=$1 AND visitor_hash=$2` + extra

	rows, err := s.readPool.Query(ctx,
		`SELECT `+eventColumns+` FROM `+s.events+` WHERE `+where+` ORDER BY occurred_at DESC, id DESC LIMIT `+arg(limit),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("behavior: list by visitor: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (behavior.Event, error) {
		return scanEvent(row)
	})
	if err != nil {
		return nil, fmt.Errorf("behavior: list by visitor scan: %w", err)
	}
	if out == nil {
		out = []behavior.Event{}
	}
	return out, nil
}

// ListSubjectEvents returns recent scope-wide behavioral events referencing a
// non-null subject, ordered newest first, for popularity rankings and priors.
func (s *Store) ListSubjectEvents(ctx context.Context, scope string, opts behavior.ListOptions) ([]behavior.Event, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	if opts.Limit < 0 || opts.Limit > behavior.MaxSubjectEventListLimit {
		return nil, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxSubjectEventListLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultSubjectEventListLimit
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	extra, err := buildListFilters(opts, arg)
	if err != nil {
		return nil, err
	}
	where := `scope=$1 AND subject_id IS NOT NULL` + extra

	rows, err := s.readPool.Query(ctx,
		`SELECT `+eventColumns+` FROM `+s.events+` WHERE `+where+` ORDER BY occurred_at DESC, id DESC LIMIT `+arg(limit),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("behavior: list subject events: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (behavior.Event, error) {
		return scanEvent(row)
	})
	if err != nil {
		return nil, fmt.Errorf("behavior: list subject events scan: %w", err)
	}
	if out == nil {
		out = []behavior.Event{}
	}
	return out, nil
}

// ListEventsPage returns a newest-first cursor-paginated page of behavioral
// events in scope (ordered by occurred_at DESC, id DESC) using a composite
// (occurred_at, id) keyset cursor bound to scope and active filters.
func (s *Store) ListEventsPage(ctx context.Context, scope string, opts behavior.ListEventsOptions) (behavior.EventPage, error) {
	page := behavior.EventPage{Items: []behavior.Event{}}
	norm, err := behavior.ValidateListEventsOptions(scope, opts)
	if err != nil {
		return page, err
	}

	args := []any{norm.Scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1`
	if norm.UserID != "" {
		where += ` AND user_id=` + arg(norm.UserID) + `::uuid`
	}
	if len(norm.Events) > 0 {
		kinds := make([]string, len(norm.Events))
		for i, k := range norm.Events {
			kinds[i] = string(k)
		}
		where += ` AND kind = ANY(` + arg(kinds) + `::text[])`
	}
	if norm.SubjectSystem != "" {
		where += ` AND subject_system=` + arg(norm.SubjectSystem)
	}
	if norm.SubjectType != "" {
		where += ` AND subject_type=` + arg(norm.SubjectType)
	}
	if norm.SubjectID != "" {
		where += ` AND subject_id=` + arg(norm.SubjectID)
	}
	if norm.Surface != "" {
		where += ` AND surface=` + arg(norm.Surface)
	}
	if !norm.Since.IsZero() {
		where += ` AND occurred_at>=` + arg(norm.Since)
	}
	if !norm.Before.IsZero() {
		where += ` AND occurred_at<` + arg(norm.Before)
	}
	if norm.Cursor != nil {
		where += ` AND (occurred_at, id) < (` + arg(norm.Cursor.At) + `::timestamptz, ` + arg(norm.Cursor.ID) + `::uuid)`
	}

	rows, err := s.readPool.Query(ctx,
		`SELECT `+eventColumns+` FROM `+s.events+` WHERE `+where+` ORDER BY occurred_at DESC, id DESC LIMIT `+arg(norm.Limit+1),
		args...,
	)
	if err != nil {
		return page, fmt.Errorf("behavior: list events page: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (behavior.Event, error) {
		return scanEvent(row)
	})
	if err != nil {
		return page, fmt.Errorf("behavior: list events page scan: %w", err)
	}
	if len(items) > norm.Limit {
		items = items[:norm.Limit]
		last := items[norm.Limit-1]
		page.NextCursor = behavior.EncodeEventCursor(norm.Scope, norm.Filter, last.OccurredAt, last.ID)
		page.HasMore = true
	}
	if items == nil {
		items = []behavior.Event{}
	}
	page.Items = items
	return page, nil
}

// RecentSubjects returns the distinct subjects a user recently interacted with
// in scope, optionally filtered by subject system and event kinds, ordered most
// recent first.
func (s *Store) RecentSubjects(ctx context.Context, scope, userID, system string, kinds []behavior.Kind, limit int) ([]behavior.RecentSubject, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return nil, err
	}
	if limit < 0 || limit > behavior.MaxListLimit {
		return nil, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxListLimit)
	}
	if limit == 0 {
		limit = behavior.DefaultListLimit
	}

	args := []any{scope, uid}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND user_id=$2 AND subject_id IS NOT NULL`

	if sys := strings.TrimSpace(system); sys != "" {
		if !behavior.ValidKey(sys) {
			return nil, fmt.Errorf("%w: invalid subject system %q", behavior.ErrInvalid, sys)
		}
		where += ` AND subject_system=` + arg(sys)
	}
	if len(kinds) > 0 {
		kindStrs := make([]string, len(kinds))
		for i, k := range kinds {
			vk, err := behavior.ValidateKind(k)
			if err != nil {
				return nil, err
			}
			kindStrs[i] = string(vk)
		}
		where += ` AND kind = ANY(` + arg(kindStrs) + `::text[])`
	}
	limitArg := arg(limit)

	query := `WITH matched AS (
	SELECT subject_system, subject_type, subject_id, kind, value, occurred_at, id
	FROM ` + s.events + `
	WHERE ` + where + `
),
agg AS (
	SELECT
		subject_system,
		subject_type,
		subject_id,
		count(*)::bigint AS event_count,
		max(occurred_at) AS last_occurred_at
	FROM matched
	GROUP BY subject_system, subject_type, subject_id
	ORDER BY last_occurred_at DESC, subject_system ASC, subject_type ASC, subject_id ASC
	LIMIT ` + limitArg + `
),
latest AS (
	SELECT DISTINCT ON (subject_system, subject_type, subject_id)
		subject_system, subject_type, subject_id, kind AS last_event, value AS last_value
	FROM matched
	ORDER BY subject_system, subject_type, subject_id, occurred_at DESC, id DESC
)
SELECT a.subject_system, a.subject_type, a.subject_id, l.last_event, l.last_value, a.event_count, a.last_occurred_at
FROM agg a
JOIN latest l
  ON l.subject_system = a.subject_system
 AND l.subject_type = a.subject_type
 AND l.subject_id = a.subject_id
ORDER BY a.last_occurred_at DESC, a.subject_system ASC, a.subject_type ASC, a.subject_id ASC`

	rows, err := s.readPool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("behavior: recent subjects: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (behavior.RecentSubject, error) {
		var rs behavior.RecentSubject
		err := row.Scan(
			&rs.Subject.System,
			&rs.Subject.Type,
			&rs.Subject.ID,
			&rs.LastEvent,
			&rs.LastValue,
			&rs.EventCount,
			&rs.LastOccurredAt,
		)
		if err == nil {
			rs.LastOccurredAt = rs.LastOccurredAt.UTC()
		}
		return rs, err
	})
	if err != nil {
		return nil, fmt.Errorf("behavior: recent subjects scan: %w", err)
	}
	if out == nil {
		out = []behavior.RecentSubject{}
	}
	return out, nil
}

// SearchNoResults returns the most frequent normalized search queries that
// returned zero results (result_count = 0) in scope over opts.Since..opts.Until.
func (s *Store) SearchNoResults(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	if !opts.Since.IsZero() && !opts.Until.IsZero() && !opts.Since.Before(opts.Until) {
		return nil, fmt.Errorf("%w: since must precede until", behavior.ErrInvalid)
	}
	if opts.Limit < 0 || opts.Limit > behavior.MaxSearchAnalyticsLimit {
		return nil, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxSearchAnalyticsLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultSearchAnalyticsLimit
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND kind='search_performed' AND result_count=0 AND nullif(trim(coalesce(properties->>'query', '')), '') IS NOT NULL`
	if !opts.Since.IsZero() {
		where += ` AND occurred_at>=` + arg(opts.Since.UTC())
	}
	if !opts.Until.IsZero() {
		where += ` AND occurred_at<` + arg(opts.Until.UTC())
	}
	limitArg := arg(limit)

	query := `SELECT
	lower(trim(properties->>'query')) AS query,
	count(*)::bigint AS cnt,
	max(occurred_at) AS last_seen_at
FROM ` + s.events + `
WHERE ` + where + `
GROUP BY lower(trim(properties->>'query'))
ORDER BY cnt DESC, last_seen_at DESC, query ASC
LIMIT ` + limitArg

	rows, err := s.readPool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("behavior: search no-results: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (behavior.NoResultQuery, error) {
		var q behavior.NoResultQuery
		err := row.Scan(&q.Query, &q.Count, &q.LastSeenAt)
		if err == nil {
			q.LastSeenAt = q.LastSeenAt.UTC()
		}
		return q, err
	})
	if err != nil {
		return nil, fmt.Errorf("behavior: search no-results scan: %w", err)
	}
	if out == nil {
		out = []behavior.NoResultQuery{}
	}
	return out, nil
}

// SearchAnalytics aggregates search volume, zero-result rate, click-through
// rate, average click position, MRR, top queries, and top zero-result queries
// for scope.
func (s *Store) SearchAnalytics(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}
	if !opts.Since.IsZero() && !opts.Until.IsZero() && !opts.Since.Before(opts.Until) {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("%w: since must precede until", behavior.ErrInvalid)
	}
	if opts.Limit < 0 || opts.Limit > behavior.MaxSearchAnalyticsLimit {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxSearchAnalyticsLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultSearchAnalyticsLimit
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND kind='search_performed'`
	var sincePtr, untilPtr *time.Time
	if !opts.Since.IsZero() {
		t := opts.Since.UTC()
		sincePtr = &t
		where += ` AND occurred_at>=` + arg(t)
	}
	if !opts.Until.IsZero() {
		t := opts.Until.UTC()
		untilPtr = &t
		where += ` AND occurred_at<` + arg(t)
	}

	query := `WITH searches AS (
	SELECT id, request_id, result_count, occurred_at
	FROM ` + s.events + `
	WHERE ` + where + `
),
clicks AS (
	SELECT
		s.id AS search_id,
		c.id AS click_id,
		c.position
	FROM searches s
	JOIN ` + s.events + ` c
	  ON c.scope = $1
	 AND s.request_id IS NOT NULL
	 AND c.request_id = s.request_id
	 AND c.kind <> 'search_performed'
	 AND c.occurred_at >= s.occurred_at
),
per_search_clicks AS (
	SELECT
		search_id,
		count(*)::bigint AS click_count,
		min(position) FILTER (WHERE position IS NOT NULL) AS best_pos
	FROM clicks
	GROUP BY search_id
),
click_stats AS (
	SELECT
		count(*)::bigint AS attributed_clicks,
		coalesce(avg(position::double precision) FILTER (WHERE position IS NOT NULL), 0)::double precision AS avg_pos
	FROM clicks
)
SELECT
	(SELECT count(*)::bigint FROM searches) AS total_searches,
	(SELECT count(*) FILTER (WHERE result_count = 0)::bigint FROM searches) AS zero_result_searches,
	(SELECT count(*)::bigint FROM per_search_clicks) AS clicked_searches,
	(SELECT attributed_clicks FROM click_stats) AS attributed_clicks,
	(SELECT avg_pos FROM click_stats) AS avg_click_pos,
	coalesce((SELECT sum(1.0 / best_pos::double precision) FROM per_search_clicks WHERE best_pos IS NOT NULL), 0)::double precision AS sum_rr`

	var (
		totalSearches      int64
		zeroResultSearches int64
		clickedSearches    int64
		attributedClicks   int64
		avgClickPos        float64
		sumRR              float64
		topQueries         []behavior.TopSearchQuery
		topNoResults       []behavior.NoResultQuery
	)

	topArgs := append(append([]any(nil), args...), limit)
	topLimitPlaceholder := "$" + strconv.Itoa(len(topArgs))
	topQuerySQL := `WITH searches AS (
	SELECT
		id,
		request_id,
		result_count,
		occurred_at,
		lower(trim(coalesce(properties->>'query', ''))) AS norm_query
	FROM ` + s.events + `
	WHERE ` + where + `
),
clicks AS (
	SELECT
		s.id AS search_id
	FROM searches s
	JOIN ` + s.events + ` c
	  ON c.scope = $1
	 AND s.request_id IS NOT NULL
	 AND c.request_id = s.request_id
	 AND c.kind <> 'search_performed'
	 AND c.occurred_at >= s.occurred_at
),
per_search_clicks AS (
	SELECT
		search_id,
		count(*)::bigint AS click_count
	FROM clicks
	GROUP BY search_id
)
SELECT
	s.norm_query AS query,
	count(*)::bigint AS cnt,
	count(*) FILTER (WHERE s.result_count = 0)::bigint AS zero_result_count,
	coalesce(sum(p.click_count), 0)::bigint AS attributed_clicks,
	count(p.search_id)::bigint AS clicked_searches,
	max(s.occurred_at) AS last_seen_at
FROM searches s
LEFT JOIN per_search_clicks p ON p.search_id = s.id
WHERE s.norm_query <> ''
GROUP BY s.norm_query
ORDER BY cnt DESC, last_seen_at DESC, query ASC
LIMIT ` + topLimitPlaceholder

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := s.readPool.QueryRow(gctx, query, args...).Scan(
			&totalSearches,
			&zeroResultSearches,
			&clickedSearches,
			&attributedClicks,
			&avgClickPos,
			&sumRR,
		); err != nil {
			return fmt.Errorf("behavior: search analytics: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		topRows, err := s.readPool.Query(gctx, topQuerySQL, topArgs...)
		if err != nil {
			return fmt.Errorf("behavior: search top queries: %w", err)
		}
		rows, err := pgx.CollectRows(topRows, func(row pgx.CollectableRow) (behavior.TopSearchQuery, error) {
			var (
				tq              behavior.TopSearchQuery
				clickedForQuery int64
			)
			if err := row.Scan(
				&tq.Query,
				&tq.Count,
				&tq.ZeroResultCount,
				&tq.AttributedClicks,
				&clickedForQuery,
				&tq.LastSeenAt,
			); err != nil {
				return behavior.TopSearchQuery{}, err
			}
			if tq.Count > 0 {
				tq.ClickThroughRate = float64(clickedForQuery) / float64(tq.Count)
			}
			tq.LastSeenAt = tq.LastSeenAt.UTC()
			return tq, nil
		})
		if err != nil {
			return fmt.Errorf("behavior: search top queries scan: %w", err)
		}
		if rows == nil {
			rows = []behavior.TopSearchQuery{}
		}
		topQueries = rows
		return nil
	})
	g.Go(func() error {
		res, err := s.SearchNoResults(gctx, scope, opts)
		if err != nil {
			return err
		}
		topNoResults = res
		return nil
	})
	if err := g.Wait(); err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}

	var zeroRate, ctr, mrr float64
	if totalSearches > 0 {
		zeroRate = float64(zeroResultSearches) / float64(totalSearches)
		ctr = float64(clickedSearches) / float64(totalSearches)
		mrr = sumRR / float64(totalSearches)
	}

	return behavior.SearchAnalyticsSummary{
		Scope:                scope,
		Since:                sincePtr,
		Until:                untilPtr,
		TotalSearches:        totalSearches,
		ZeroResultSearches:   zeroResultSearches,
		ZeroResultRate:       zeroRate,
		AttributedClicks:     attributedClicks,
		ClickThroughRate:     ctr,
		AverageClickPosition: avgClickPos,
		MRR:                  mrr,
		TopQueries:           topQueries,
		TopNoResultQueries:   topNoResults,
	}, nil
}

// EventUsage aggregates behavioral event volume, unique subjects (signed-in and
// anonymous), breakdown by event kind and surface, and daily UTC buckets for scope.
func (s *Store) EventUsage(ctx context.Context, scope string, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return behavior.EventUsageSummary{}, err
	}
	if !opts.Since.IsZero() && !opts.Until.IsZero() && !opts.Since.Before(opts.Until) {
		return behavior.EventUsageSummary{}, fmt.Errorf("%w: since must precede until", behavior.ErrInvalid)
	}
	if opts.Limit < 0 || opts.Limit > behavior.MaxEventUsageLimit {
		return behavior.EventUsageSummary{}, fmt.Errorf("%w: limit must be 0-%d", behavior.ErrInvalid, behavior.MaxEventUsageLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = behavior.DefaultEventUsageLimit
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1`
	var sincePtr, untilPtr *time.Time
	if !opts.Since.IsZero() {
		t := opts.Since.UTC()
		sincePtr = &t
		where += ` AND occurred_at>=` + arg(t)
	}
	if !opts.Until.IsZero() {
		t := opts.Until.UTC()
		untilPtr = &t
		where += ` AND occurred_at<` + arg(t)
	}

	const subjectExpr = `coalesce('u:' || user_id::text, 'v:' || encode(visitor_hash, 'hex'))`

	var (
		totalEvents     int64
		uniqueSubjects  int64
		uniqueUsers     int64
		uniqueAnonymous int64
		byKind          []behavior.EventKindCount
		bySurface       []behavior.EventSurfaceCount
		daily           []behavior.EventUsageBucket
	)
	totalsSQL := `SELECT
	count(*)::bigint AS total_events,
	count(DISTINCT ` + subjectExpr + `)::bigint AS unique_subjects,
	count(DISTINCT user_id) FILTER (WHERE user_id IS NOT NULL)::bigint AS unique_users,
	count(DISTINCT visitor_hash) FILTER (WHERE user_id IS NULL AND visitor_hash IS NOT NULL)::bigint AS unique_anonymous
FROM ` + s.events + `
WHERE ` + where

	limitArgs := append(append([]any(nil), args...), limit)
	limitPlaceholder := "$" + strconv.Itoa(len(limitArgs))

	byKindSQL := `SELECT
	kind,
	count(*)::bigint AS cnt,
	count(DISTINCT ` + subjectExpr + `)::bigint AS unique_subjects
FROM ` + s.events + `
WHERE ` + where + `
GROUP BY kind
ORDER BY cnt DESC, kind ASC
LIMIT ` + limitPlaceholder

	bySurfaceSQL := `SELECT
	surface,
	count(*)::bigint AS cnt
FROM ` + s.events + `
WHERE ` + where + `
GROUP BY surface
ORDER BY cnt DESC, surface ASC
LIMIT ` + limitPlaceholder

	dailySQL := `SELECT
	to_char(date_trunc('day', occurred_at AT TIME ZONE 'UTC'), 'YYYY-MM-DD') AS day,
	count(*)::bigint AS total_events,
	count(DISTINCT ` + subjectExpr + `)::bigint AS unique_subjects,
	count(*) FILTER (WHERE kind = 'search_performed')::bigint AS searches
FROM ` + s.events + `
WHERE ` + where + `
GROUP BY 1
ORDER BY 1 ASC`

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := s.readPool.QueryRow(gctx, totalsSQL, args...).Scan(
			&totalEvents,
			&uniqueSubjects,
			&uniqueUsers,
			&uniqueAnonymous,
		); err != nil {
			return fmt.Errorf("behavior: event usage totals: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		kindRows, err := s.readPool.Query(gctx, byKindSQL, limitArgs...)
		if err != nil {
			return fmt.Errorf("behavior: event usage by kind: %w", err)
		}
		rows, err := pgx.CollectRows(kindRows, func(row pgx.CollectableRow) (behavior.EventKindCount, error) {
			var k behavior.EventKindCount
			err := row.Scan(&k.Kind, &k.Count, &k.UniqueSubjects)
			return k, err
		})
		if err != nil {
			return fmt.Errorf("behavior: event usage by kind scan: %w", err)
		}
		if rows == nil {
			rows = []behavior.EventKindCount{}
		}
		byKind = rows
		return nil
	})
	g.Go(func() error {
		surfaceRows, err := s.readPool.Query(gctx, bySurfaceSQL, limitArgs...)
		if err != nil {
			return fmt.Errorf("behavior: event usage by surface: %w", err)
		}
		rows, err := pgx.CollectRows(surfaceRows, func(row pgx.CollectableRow) (behavior.EventSurfaceCount, error) {
			var sf behavior.EventSurfaceCount
			err := row.Scan(&sf.Surface, &sf.Count)
			return sf, err
		})
		if err != nil {
			return fmt.Errorf("behavior: event usage by surface scan: %w", err)
		}
		if rows == nil {
			rows = []behavior.EventSurfaceCount{}
		}
		bySurface = rows
		return nil
	})
	g.Go(func() error {
		dailyRows, err := s.readPool.Query(gctx, dailySQL, args...)
		if err != nil {
			return fmt.Errorf("behavior: event usage daily: %w", err)
		}
		rows, err := pgx.CollectRows(dailyRows, func(row pgx.CollectableRow) (behavior.EventUsageBucket, error) {
			var b behavior.EventUsageBucket
			err := row.Scan(&b.Day, &b.TotalEvents, &b.UniqueSubjects, &b.Searches)
			return b, err
		})
		if err != nil {
			return fmt.Errorf("behavior: event usage daily scan: %w", err)
		}
		if rows == nil {
			rows = []behavior.EventUsageBucket{}
		}
		daily = rows
		return nil
	})
	if err := g.Wait(); err != nil {
		return behavior.EventUsageSummary{}, err
	}

	return behavior.EventUsageSummary{
		Scope:           scope,
		Since:           sincePtr,
		Until:           untilPtr,
		TotalEvents:     totalEvents,
		UniqueSubjects:  uniqueSubjects,
		UniqueUsers:     uniqueUsers,
		UniqueAnonymous: uniqueAnonymous,
		ByKind:          byKind,
		BySurface:       bySurface,
		Daily:           daily,
	}, nil
}

// EraseUserTx atomically deletes all visitor links for userID in scope
// (RETURNING visitor_hash) and deletes all behavior_events matching user_id OR
// any of the deleted visitor hashes inside the host's account-erasure
// transaction. Satisfies inbox.UserEraser.
func (s *Store) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	_, err := s.EraseUserReturningHashesTx(ctx, tx, scope, userID)
	return err
}

// EraseUserReturningHashesTx performs EraseUserTx and returns the deleted
// 32-byte visitor hashes so callers (such as standalone cross-subsystem GDPR
// erasure) can also erase anonymous pre-login poll votes in the same
// transaction.
func (s *Store) EraseUserReturningHashesTx(ctx context.Context, tx pgx.Tx, scope, userID string) ([][]byte, error) {
	if tx == nil {
		return nil, fmt.Errorf("%w: transaction required", behavior.ErrInvalid)
	}
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return nil, err
	}

	linkRows, err := tx.Query(ctx,
		`DELETE FROM `+s.links+` WHERE scope=$1 AND user_id=$2 RETURNING visitor_hash`,
		scope, uid,
	)
	if err != nil {
		return nil, fmt.Errorf("behavior: erase visitor links: %w", err)
	}
	hashes, err := pgx.CollectRows(linkRows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, fmt.Errorf("behavior: collect erased visitor hashes: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`DELETE FROM `+s.events+` WHERE scope=$1 AND user_id=$2`,
		scope, uid,
	); err != nil {
		return nil, fmt.Errorf("behavior: erase user events: %w", err)
	}
	if len(hashes) > 0 {
		if _, err := tx.Exec(ctx,
			`DELETE FROM `+s.events+` WHERE scope=$1 AND visitor_hash = ANY($2::bytea[])`,
			scope, hashes,
		); err != nil {
			return nil, fmt.Errorf("behavior: erase visitor events: %w", err)
		}
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM `+s.readingState+` WHERE scope=$1 AND user_id=$2`,
		scope, uid,
	); err != nil {
		return nil, fmt.Errorf("behavior: erase reading state: %w", err)
	}
	return hashes, nil
}

// PruneVisitorLinks deletes stale orphaned visitor links older than cutoff
// across all scopes in bounded batches (default/max 1000) using
// FOR UPDATE SKIP LOCKED and returns the total number of deleted links.
func (s *Store) PruneVisitorLinks(ctx context.Context, cutoff time.Time, batchSize int) (int64, error) {
	if batchSize < 0 || batchSize > behavior.MaxPruneBatch {
		return 0, fmt.Errorf("%w: batch_size must be 0-%d", behavior.ErrInvalid, behavior.MaxPruneBatch)
	}
	if batchSize == 0 {
		batchSize = behavior.DefaultPruneBatch
	}
	cutoff = cutoff.UTC()
	var total int64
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
			cutoff, batchSize,
		)
		if err != nil {
			return total, fmt.Errorf("behavior: prune visitor links: %w", err)
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < int64(batchSize) {
			break
		}
	}
	return total, nil
}

// Prune deletes expired unlinked events (default 30d), expired user-linked
// events (default 180d), and stale orphaned visitor links across all scopes in
// bounded batches (default/max 1000) using FOR UPDATE SKIP LOCKED. It returns
// the total number of deleted event rows.
func (s *Store) Prune(ctx context.Context, opts behavior.PruneOptions) (int64, error) {
	now := opts.Now
	if now.IsZero() {
		now = s.now().UTC()
	} else {
		now = now.UTC()
	}
	unlinkedRetain := opts.UnlinkedRetain
	if unlinkedRetain <= 0 {
		unlinkedRetain = s.unlinkedRetain
	}
	linkedRetain := opts.LinkedRetain
	if linkedRetain <= 0 {
		linkedRetain = s.linkedRetain
	}
	if opts.BatchSize < 0 || opts.BatchSize > behavior.MaxPruneBatch {
		return 0, fmt.Errorf("%w: batch_size must be 0-%d", behavior.ErrInvalid, behavior.MaxPruneBatch)
	}
	batchSize := opts.BatchSize
	if batchSize == 0 {
		batchSize = behavior.DefaultPruneBatch
	}

	unlinkedCutoff := now.Add(-unlinkedRetain)
	linkedCutoff := now.Add(-linkedRetain)

	var deleted int64
	n, err := s.pruneEvents(ctx, `user_id IS NULL AND occurred_at < $1`, unlinkedCutoff, batchSize)
	if err != nil {
		return deleted, fmt.Errorf("behavior: prune unlinked events: %w", err)
	}
	deleted += n

	n, err = s.pruneEvents(ctx, `user_id IS NOT NULL AND occurred_at < $1`, linkedCutoff, batchSize)
	if err != nil {
		return deleted, fmt.Errorf("behavior: prune linked events: %w", err)
	}
	deleted += n

	if _, err := s.PruneVisitorLinks(ctx, linkedCutoff, batchSize); err != nil {
		return deleted, err
	}

	if _, err := s.PruneReadingStateTombstones(ctx, now.Add(-activity.DefaultReadingStateTombstoneRetain), batchSize); err != nil {
		return deleted, err
	}

	return deleted, nil
}

func (s *Store) pruneEvents(ctx context.Context, cond string, cutoff time.Time, batchSize int) (int64, error) {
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
			cutoff, batchSize,
		)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < int64(batchSize) {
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
		if n, err := s.Prune(ctx, behavior.PruneOptions{
			Now:            s.now().UTC(),
			UnlinkedRetain: s.unlinkedRetain,
			LinkedRetain:   s.linkedRetain,
		}); err != nil {
			if ctx.Err() == nil {
				s.log.ErrorContext(ctx, "behavior: prune failed", "error", err)
			}
		} else if n > 0 {
			s.log.InfoContext(ctx, "behavior: pruned expired events", "count", n)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
