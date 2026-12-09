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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

const defaultPruneEvery = time.Hour

// Config binds a behavior store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// UnlinkedRetain overrides the default 30-day retention for anonymous
	// unlinked events when RunPruner runs or Prune receives <= 0.
	UnlinkedRetain time.Duration
	// LinkedRetain overrides the default 180-day retention for user-linked
	// events when RunPruner runs or Prune receives <= 0.
	LinkedRetain time.Duration
	// Logger records background pruner errors; nil uses slog.Default().
	Logger *slog.Logger
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Store persists and queries behavioral events across scopes in one PostgreSQL schema.
type Store struct {
	pool           *pgxpool.Pool
	events         string
	links          string
	unlinkedRetain time.Duration
	linkedRetain   time.Duration
	log            *slog.Logger
	now            func() time.Time
}

// Compile-time checks that *Store satisfies behavior.Recorder and behavior.Store.
var (
	_ behavior.Recorder = (*Store)(nil)
	_ behavior.Store    = (*Store)(nil)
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
	return &Store{
		pool:           pool,
		events:         schema + `.behavior_events`,
		links:          schema + `.behavior_visitor_links`,
		unlinkedRetain: unlinked,
		linkedRetain:   linked,
		log:            log,
		now:            now,
	}, nil
}

const eventColumns = `id::text,scope,occurred_at,kind,coalesce(user_id::text,''),visitor_hash,subject_system,subject_type,subject_id,surface,value,properties`

func scanEvent(row pgx.Row) (behavior.Event, error) {
	var ev behavior.Event
	var subSys, subType, subID *string
	var propsRaw []byte
	err := row.Scan(
		&ev.ID,
		&ev.Scope,
		&ev.OccurredAt,
		&ev.Kind,
		&ev.UserID,
		&ev.VisitorHash,
		&subSys,
		&subType,
		&subID,
		&ev.Surface,
		&ev.Value,
		&propsRaw,
	)
	if err != nil {
		return behavior.Event{}, err
	}
	ev.OccurredAt = ev.OccurredAt.UTC()
	if subSys != nil && subType != nil && subID != nil {
		ev.Subject = &behavior.Subject{System: *subSys, Type: *subType, ID: *subID}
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

func (s *Store) insertSQL() string {
	return `INSERT INTO ` + s.events + ` (
	scope,occurred_at,kind,user_id,visitor_hash,subject_system,subject_type,subject_id,surface,value,properties
) VALUES (
	$1,$2,$3,
	coalesce($4::uuid, (SELECT user_id FROM ` + s.links + ` WHERE scope=$1 AND visitor_hash=$5::bytea)),
	$5::bytea,$6,$7,$8,$9,$10,$11::jsonb
) RETURNING ` + eventColumns
}

func prepareEventArgs(ev behavior.Event, defaultNow time.Time) ([]any, error) {
	occurredAt := ev.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = defaultNow
	}
	var userID, visitorHash, subSys, subType, subID, val any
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
	propsJSON := []byte("{}")
	if len(ev.Properties) > 0 {
		var err error
		propsJSON, err = json.Marshal(ev.Properties)
		if err != nil {
			return nil, fmt.Errorf("%w: marshal properties: %w", behavior.ErrInvalid, err)
		}
	}
	return []any{
		ev.Scope, occurredAt, string(ev.Kind), userID, visitorHash,
		subSys, subType, subID, ev.Surface, val, propsJSON,
	}, nil
}

// Record validates and persists one behavioral event. If UserID is empty and
// VisitorHash was previously linked via Identify, user_id is populated automatically.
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
	stored, err := scanEvent(s.pool.QueryRow(ctx, s.insertSQL(), args...))
	if err != nil {
		return behavior.Event{}, fmt.Errorf("behavior: record event: %w", err)
	}
	return stored, nil
}

// RecordBatch validates every event upfront and persists up to
// behavior.MaxBatchSize events atomically in a single transaction, preserving
// input order.
func (s *Store) RecordBatch(ctx context.Context, inputs []behavior.EventInput) ([]behavior.Event, error) {
	if len(inputs) == 0 {
		return []behavior.Event{}, nil
	}
	if len(inputs) > behavior.MaxBatchSize {
		return nil, fmt.Errorf("%w: batch exceeds %d events", behavior.ErrInvalid, behavior.MaxBatchSize)
	}
	now := s.now().UTC().Truncate(time.Microsecond)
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
		argSets[i] = args
	}

	query := s.insertSQL()
	out := make([]behavior.Event, len(inputs))
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for _, args := range argSets {
			batch.Queue(query, args...)
		}
		br := tx.SendBatch(ctx, batch)
		defer br.Close()
		for i := range argSets {
			stored, err := scanEvent(br.QueryRow())
			if err != nil {
				return fmt.Errorf("behavior: record batch event %d: %w", i, err)
			}
			out[i] = stored
		}
		return br.Close()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Identify atomically links an anonymous high-entropy visitorToken to userID in
// scope (first-link-wins via ON CONFLICT DO NOTHING so shared devices never
// steal an existing link) and backfills user_id on unlinked events within the
// trailing 30 days. It returns the number of backfilled events.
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

	var backfilled int64
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var linkedUserID string
		err := tx.QueryRow(ctx,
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
			// Already linked to another user: never overwrite or backfill across users.
			if linkedUserID != uid {
				return nil
			}
		} else if err != nil {
			return err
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
		return 0, fmt.Errorf("behavior: identify: %w", err)
	}
	return backfilled, nil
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

	rows, err := s.pool.Query(ctx,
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

	rows, err := s.pool.Query(ctx,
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

	rows, err := s.pool.Query(ctx,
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
		subject_system, subject_type, subject_id, kind AS last_kind, value AS last_value
	FROM matched
	ORDER BY subject_system, subject_type, subject_id, occurred_at DESC, id DESC
)
SELECT a.subject_system, a.subject_type, a.subject_id, l.last_kind, l.last_value, a.event_count, a.last_occurred_at
FROM agg a
JOIN latest l
  ON l.subject_system = a.subject_system
 AND l.subject_type = a.subject_type
 AND l.subject_id = a.subject_id
ORDER BY a.last_occurred_at DESC, a.subject_system ASC, a.subject_type ASC, a.subject_id ASC`

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("behavior: recent subjects: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (behavior.RecentSubject, error) {
		var rs behavior.RecentSubject
		err := row.Scan(
			&rs.Subject.System,
			&rs.Subject.Type,
			&rs.Subject.ID,
			&rs.LastKind,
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
	return hashes, nil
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
			linkedCutoff, batchSize,
		)
		if err != nil {
			return deleted, fmt.Errorf("behavior: prune visitor links: %w", err)
		}
		if tag.RowsAffected() < int64(batchSize) {
			break
		}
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
