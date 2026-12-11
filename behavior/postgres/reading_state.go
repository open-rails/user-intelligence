package postgres

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
)

const readingStateColumns = `scope,user_id::text,content_id,content_kind,version_id,coalesce(to_char(day, 'YYYY-MM-DD'), ''),last_seen,outcome,furthest,position,hidden,deleted_at,updated_at,change_seq`

func (s *Store) readingStateNextSeqExpr() string {
	return `nextval('` + strings.ReplaceAll(s.readingStateSeq, "'", "''") + `')`
}

func scanReadingState(row pgx.Row) (activity.ReadingState, error) {
	var (
		rs       activity.ReadingState
		furthest int32
		pos      *int32
	)
	err := row.Scan(
		&rs.Scope,
		&rs.UserID,
		&rs.ContentID,
		&rs.ContentKind,
		&rs.VersionID,
		&rs.Day,
		&rs.LastSeen,
		&rs.Outcome,
		&furthest,
		&pos,
		&rs.Hidden,
		&rs.DeletedAt,
		&rs.UpdatedAt,
		&rs.ChangeSeq,
	)
	if err != nil {
		return activity.ReadingState{}, err
	}
	if furthest > 0 {
		rs.Furthest = uint32(furthest)
	}
	if pos != nil && *pos >= 0 {
		p := uint32(*pos)
		rs.Position = &p
	}
	if rs.LastSeen != nil {
		t := rs.LastSeen.UTC()
		rs.LastSeen = &t
	}
	if rs.DeletedAt != nil {
		t := rs.DeletedAt.UTC()
		rs.DeletedAt = &t
	}
	rs.UpdatedAt = rs.UpdatedAt.UTC()
	return rs, nil
}

func clampInt32(v uint32) int32 {
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(v)
}

func truncateUTF8(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if strings.ContainsRune(s, 0) {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return strings.TrimSpace(s[:end])
}

type readingStateKey struct {
	userID    uuid.UUID
	contentID uuid.UUID
}

// collapseReadingStateDeltas deduplicates deltas sharing (user_id, content_id)
// in arrival order so a set-based INSERT ... ON CONFLICT DO UPDATE never hits
// PostgreSQL error 21000 ("cannot affect row a second time").
func collapseReadingStateDeltas(deltas []activity.ReadingStateDelta) []activity.ReadingStateDelta {
	idxByKey := make(map[readingStateKey]int, len(deltas))
	out := make([]activity.ReadingStateDelta, 0, len(deltas))
	for _, d := range deltas {
		if d.UserID == uuid.Nil || d.ContentID == uuid.Nil {
			continue
		}
		k := readingStateKey{userID: d.UserID, contentID: d.ContentID}
		if idx, dup := idxByKey[k]; dup {
			cur := &out[idx]
			if kind := truncateUTF8(d.ContentKind, activity.MaxContentKindBytes); kind != "" {
				cur.ContentKind = kind
			}
			if vid := truncateUTF8(d.VersionID, activity.MaxVersionIDBytes); vid != "" {
				cur.VersionID = vid
			}
			if !d.Day.IsZero() && (cur.Day.IsZero() || d.Day.Before(cur.Day)) {
				cur.Day = d.Day
			}
			if !d.LastSeen.IsZero() && (cur.LastSeen.IsZero() || d.LastSeen.After(cur.LastSeen)) {
				cur.LastSeen = d.LastSeen
			}
			if d.Outcome > cur.Outcome {
				cur.Outcome = d.Outcome
			}
			if d.Furthest > cur.Furthest {
				cur.Furthest = d.Furthest
			}
			if d.Position != nil {
				v := *d.Position
				cur.Position = &v
			}
			if d.Hidden != nil {
				v := *d.Hidden
				cur.Hidden = &v
			}
			continue
		}
		cp := d
		cp.ContentKind = truncateUTF8(d.ContentKind, activity.MaxContentKindBytes)
		cp.VersionID = truncateUTF8(d.VersionID, activity.MaxVersionIDBytes)
		if d.Position != nil {
			v := *d.Position
			cp.Position = &v
		}
		if d.Hidden != nil {
			v := *d.Hidden
			cp.Hidden = &v
		}
		idxByKey[k] = len(out)
		out = append(out, cp)
	}
	return out
}

func sortReadingStateDeltas(deltas []activity.ReadingStateDelta) {
	sort.Slice(deltas, func(i, j int) bool {
		ui, uj := deltas[i].UserID.String(), deltas[j].UserID.String()
		if ui != uj {
			return ui < uj
		}
		return deltas[i].ContentID.String() < deltas[j].ContentID.String()
	})
}

func (s *Store) buildReadingStateUnnestSQL(explicitHidden bool) string {
	nextSeq := s.readingStateNextSeqExpr()
	var (
		hiddenSelect string
		unnestArgs   string
		unnestCols   string
		nowParam     string
		hiddenUpdate string
	)
	if explicitHidden {
		hiddenSelect = `u.hidden`
		unnestArgs = `$2::uuid[],$3::text[],$4::text[],$5::text[],$6::text[]::date[],$7::timestamptz[],$8::smallint[],$9::integer[],$10::integer[],$11::boolean[]`
		unnestCols = `user_id,content_id,content_kind,version_id,day,last_seen,outcome,furthest,position,hidden`
		nowParam = `$12::timestamptz`
		hiddenUpdate = `EXCLUDED.hidden`
	} else {
		hiddenSelect = `false`
		unnestArgs = `$2::uuid[],$3::text[],$4::text[],$5::text[],$6::text[]::date[],$7::timestamptz[],$8::smallint[],$9::integer[],$10::integer[]`
		unnestCols = `user_id,content_id,content_kind,version_id,day,last_seen,outcome,furthest,position`
		nowParam = `$11::timestamptz`
		hiddenUpdate = `CASE WHEN r.deleted_at IS NOT NULL THEN false ELSE r.hidden END`
	}
	return `INSERT INTO ` + s.readingState + ` AS r (
	scope,user_id,content_id,content_kind,version_id,day,last_seen,outcome,furthest,position,hidden,deleted_at,updated_at,change_seq
)
SELECT
	$1,u.user_id,u.content_id,u.content_kind,u.version_id,u.day,u.last_seen,u.outcome,u.furthest,u.position,` + hiddenSelect + `,NULL,` + nowParam + `,` + nextSeq + `
FROM unnest(` + unnestArgs + `) AS u(` + unnestCols + `)
ON CONFLICT (scope, user_id, content_id) DO UPDATE SET
	deleted_at = NULL,
	content_kind = CASE
		WHEN EXCLUDED.content_kind <> '' THEN EXCLUDED.content_kind
		WHEN r.deleted_at IS NOT NULL THEN ''
		ELSE r.content_kind
	END,
	version_id = CASE
		WHEN EXCLUDED.version_id <> '' THEN EXCLUDED.version_id
		WHEN r.deleted_at IS NOT NULL THEN ''
		ELSE r.version_id
	END,
	day = CASE
		WHEN r.deleted_at IS NOT NULL THEN EXCLUDED.day
		WHEN r.day IS NULL THEN EXCLUDED.day
		WHEN EXCLUDED.day IS NULL THEN r.day
		ELSE LEAST(r.day, EXCLUDED.day)
	END,
	last_seen = CASE
		WHEN r.deleted_at IS NOT NULL THEN EXCLUDED.last_seen
		WHEN r.last_seen IS NULL THEN EXCLUDED.last_seen
		WHEN EXCLUDED.last_seen IS NULL THEN r.last_seen
		ELSE GREATEST(r.last_seen, EXCLUDED.last_seen)
	END,
	outcome = CASE
		WHEN r.deleted_at IS NOT NULL THEN EXCLUDED.outcome
		ELSE GREATEST(r.outcome, EXCLUDED.outcome)
	END,
	furthest = CASE
		WHEN r.deleted_at IS NOT NULL THEN EXCLUDED.furthest
		ELSE GREATEST(r.furthest, EXCLUDED.furthest)
	END,
	position = CASE
		WHEN r.deleted_at IS NOT NULL THEN EXCLUDED.position
		WHEN EXCLUDED.position IS NOT NULL THEN EXCLUDED.position
		ELSE r.position
	END,
	hidden = ` + hiddenUpdate + `,
	updated_at = EXCLUDED.updated_at,
	change_seq = EXCLUDED.change_seq`
}

func readingStateUnnestArgs(scope string, deltas []activity.ReadingStateDelta, explicitHidden bool, now time.Time) []any {
	n := len(deltas)
	userIDs := make([]string, n)
	contentIDs := make([]string, n)
	contentKinds := make([]string, n)
	versionIDs := make([]string, n)
	days := make([]*string, n)
	lastSeens := make([]*time.Time, n)
	outcomes := make([]int16, n)
	furthests := make([]int32, n)
	positions := make([]*int32, n)
	var hiddens []bool
	if explicitHidden {
		hiddens = make([]bool, n)
	}
	for i, d := range deltas {
		userIDs[i] = d.UserID.String()
		contentIDs[i] = d.ContentID.String()
		contentKinds[i] = d.ContentKind
		versionIDs[i] = d.VersionID
		if !d.Day.IsZero() {
			dayStr := d.Day.UTC().Format(time.DateOnly)
			days[i] = &dayStr
		}
		if !d.LastSeen.IsZero() {
			ts := d.LastSeen.UTC().Truncate(time.Microsecond)
			lastSeens[i] = &ts
		}
		outcomes[i] = d.Outcome
		furthests[i] = clampInt32(d.Furthest)
		if d.Position != nil {
			p := clampInt32(*d.Position)
			positions[i] = &p
		}
		if explicitHidden {
			hiddens[i] = *d.Hidden
		}
	}
	if explicitHidden {
		return []any{scope, userIDs, contentIDs, contentKinds, versionIDs, days, lastSeens, outcomes, furthests, positions, hiddens, now}
	}
	return []any{scope, userIDs, contentIDs, contentKinds, versionIDs, days, lastSeens, outcomes, furthests, positions, now}
}

// ApplyReadingStates upserts collapsed reading_state deltas using set-based
// INSERT ... SELECT FROM unnest(...) ON CONFLICT DO UPDATE (single nextval per
// row). When a delta arrives for a previously soft-deleted row (deleted_at IS
// NOT NULL), it resurrects cleanly with fresh outcome/furthest/position/hidden/
// day/version_id rather than inheriting stale deleted progress; otherwise it
// merges earliest day, latest last_seen, max outcome/furthest, latest
// position/version_id, explicit hidden toggle, and bumps change_seq.
func (s *Store) ApplyReadingStates(ctx context.Context, scope string, deltas []activity.ReadingStateDelta) error {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return err
	}
	if len(deltas) == 0 {
		return nil
	}

	collapsed := collapseReadingStateDeltas(deltas)
	if len(collapsed) == 0 {
		return nil
	}

	var implicit, explicit []activity.ReadingStateDelta
	for _, d := range collapsed {
		if d.Hidden != nil {
			explicit = append(explicit, d)
		} else {
			implicit = append(implicit, d)
		}
	}
	sortReadingStateDeltas(implicit)
	sortReadingStateDeltas(explicit)

	now := s.now().UTC().Truncate(time.Microsecond)

	// Fast path: 100% implicit (progress/open) or 100% explicit (hide/unhide)
	// executes as a single auto-committed set-based SQL statement.
	if len(implicit) > 0 && len(explicit) == 0 {
		if _, err := s.pool.Exec(ctx, s.buildReadingStateUnnestSQL(false), readingStateUnnestArgs(scope, implicit, false, now)...); err != nil {
			return fmt.Errorf("behavior: apply reading state: %w", err)
		}
		return nil
	}
	if len(explicit) > 0 && len(implicit) == 0 {
		if _, err := s.pool.Exec(ctx, s.buildReadingStateUnnestSQL(true), readingStateUnnestArgs(scope, explicit, true, now)...); err != nil {
			return fmt.Errorf("behavior: apply reading state: %w", err)
		}
		return nil
	}

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, s.buildReadingStateUnnestSQL(false), readingStateUnnestArgs(scope, implicit, false, now)...); err != nil {
			return fmt.Errorf("behavior: apply reading state: %w", err)
		}
		if _, err := tx.Exec(ctx, s.buildReadingStateUnnestSQL(true), readingStateUnnestArgs(scope, explicit, true, now)...); err != nil {
			return fmt.Errorf("behavior: apply reading state (explicit hidden): %w", err)
		}
		return nil
	})
}

// ListReadingState returns a keyset-paginated page of active (non-deleted)
// reading_state rows for (scope, userID) ordered by (last_seen DESC NULLS LAST,
// content_id ASC).
func (s *Store) ListReadingState(ctx context.Context, scope, userID string, opts activity.ListReadingStateOptions) (activity.ReadingStatePage, error) {
	page := activity.ReadingStatePage{Items: []activity.ReadingState{}}
	norm, err := activity.ValidateListReadingStateOptions(scope, userID, opts)
	if err != nil {
		return page, err
	}

	args := []any{norm.Scope, norm.UserID}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND user_id=$2::uuid AND deleted_at IS NULL`
	if norm.ContentKind != "" {
		where += ` AND content_kind=` + arg(norm.ContentKind)
	}
	if len(norm.ContentIDs) > 0 {
		where += ` AND content_id = ANY(` + arg(norm.ContentIDs) + `::text[])`
	}
	if norm.Hidden != nil {
		where += ` AND hidden=` + arg(*norm.Hidden)
	}
	if norm.MinOutcome != nil {
		where += ` AND outcome>=` + arg(*norm.MinOutcome)
	}
	if norm.Cursor != nil {
		if norm.Cursor.LastSeen != nil {
			lsArg := arg(*norm.Cursor.LastSeen)
			cidArg := arg(norm.Cursor.ContentID)
			where += ` AND (last_seen < ` + lsArg + `::timestamptz OR (last_seen = ` + lsArg + `::timestamptz AND content_id > ` + cidArg + `) OR last_seen IS NULL)`
		} else {
			cidArg := arg(norm.Cursor.ContentID)
			where += ` AND (last_seen IS NULL AND content_id > ` + cidArg + `)`
		}
	}

	rows, err := s.readPool.Query(ctx,
		`SELECT `+readingStateColumns+` FROM `+s.readingState+` WHERE `+where+` ORDER BY last_seen DESC NULLS LAST, content_id ASC LIMIT `+arg(norm.Limit+1),
		args...,
	)
	if err != nil {
		return page, fmt.Errorf("behavior: list reading state: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (activity.ReadingState, error) {
		return scanReadingState(row)
	})
	if err != nil {
		return page, fmt.Errorf("behavior: list reading state scan: %w", err)
	}
	if len(items) > norm.Limit {
		items = items[:norm.Limit]
		last := items[norm.Limit-1]
		page.NextCursor = activity.EncodeReadingStateListCursor(norm.Scope, norm.Filter, last.LastSeen, last.ContentID)
		page.HasMore = true
	}
	if items == nil {
		items = []activity.ReadingState{}
	}
	page.Items = items
	return page, nil
}

// DeleteReadingState soft-deletes one (scope, userID, contentID) reading_state
// row and advances its change_seq so incremental sync consumers observe the
// tombstone. Idempotent when the row does not exist or is already deleted.
func (s *Store) DeleteReadingState(ctx context.Context, scope, userID, contentID string) error {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return fmt.Errorf("%w: %v", activity.ErrInvalid, err)
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return fmt.Errorf("%w: %v", activity.ErrInvalid, err)
	}
	cid, err := activity.ValidateContentID(contentID)
	if err != nil {
		return err
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	if _, err := s.pool.Exec(ctx,
		`UPDATE `+s.readingState+`
SET deleted_at = $4, updated_at = $4, change_seq = `+s.readingStateNextSeqExpr()+`
WHERE scope = $1 AND user_id = $2::uuid AND content_id = $3 AND deleted_at IS NULL`,
		scope, uid, cid, now,
	); err != nil {
		return fmt.Errorf("behavior: delete reading state: %w", err)
	}
	return nil
}

// ClearReadingState soft-deletes all active reading_state rows for
// (scope, userID) (optionally restricted to contentKind), advancing change_seq
// on each soft-deleted row, and returns the number of rows soft-deleted.
func (s *Store) ClearReadingState(ctx context.Context, scope, userID, contentKind string) (int64, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", activity.ErrInvalid, err)
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", activity.ErrInvalid, err)
	}
	kind, err := activity.ValidateOptionalContentKind(contentKind)
	if err != nil {
		return 0, err
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	args := []any{scope, uid, now}
	where := `scope = $1 AND user_id = $2::uuid AND deleted_at IS NULL`
	if kind != "" {
		where += ` AND content_kind = $4`
		args = append(args, kind)
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE `+s.readingState+`
SET deleted_at = $3, updated_at = $3, change_seq = `+s.readingStateNextSeqExpr()+`
WHERE `+where,
		args...,
	)
	if err != nil {
		return 0, fmt.Errorf("behavior: clear reading state: %w", err)
	}
	return tag.RowsAffected(), nil
}

// ListReadingStateChanges returns incremental reading_state changes (including
// soft-deleted tombstones with deleted_at != nil) ordered by change_seq ASC.
// NextCursor is always populated at the high-water mark so callers can resume
// polling continuously even when caught up.
func (s *Store) ListReadingStateChanges(ctx context.Context, scope string, opts activity.ListReadingStateChangesOptions) (activity.ReadingStateChangesPage, error) {
	page := activity.ReadingStateChangesPage{Changes: []activity.ReadingState{}}
	norm, err := activity.ValidateListReadingStateChangesOptions(scope, opts)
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
	if norm.Cursor != nil {
		where += ` AND change_seq>` + arg(norm.Cursor.Seq)
	} else if !norm.Since.IsZero() {
		where += ` AND updated_at>=` + arg(norm.Since)
	}

	rows, err := s.readPool.Query(ctx,
		`SELECT `+readingStateColumns+` FROM `+s.readingState+` WHERE `+where+` ORDER BY change_seq ASC LIMIT `+arg(norm.Limit+1),
		args...,
	)
	if err != nil {
		return page, fmt.Errorf("behavior: list reading state changes: %w", err)
	}
	changes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (activity.ReadingState, error) {
		return scanReadingState(row)
	})
	if err != nil {
		return page, fmt.Errorf("behavior: list reading state changes scan: %w", err)
	}

	if len(changes) > norm.Limit {
		changes = changes[:norm.Limit]
		page.HasMore = true
	}
	if changes == nil {
		changes = []activity.ReadingState{}
	}
	page.Changes = changes

	var highWater int64
	switch {
	case len(changes) > 0:
		highWater = changes[len(changes)-1].ChangeSeq
	case norm.Cursor != nil:
		highWater = norm.Cursor.Seq
	default:
		hwArgs := []any{norm.Scope}
		hwWhere := `scope=$1`
		if norm.UserID != "" {
			hwWhere += ` AND user_id=$2::uuid`
			hwArgs = append(hwArgs, norm.UserID)
		}
		if err := s.readPool.QueryRow(ctx,
			`SELECT coalesce(max(change_seq), 0)::bigint FROM `+s.readingState+` WHERE `+hwWhere,
			hwArgs...,
		).Scan(&highWater); err != nil {
			return page, fmt.Errorf("behavior: reading state changes high-water: %w", err)
		}
	}
	page.NextCursor = activity.EncodeReadingStateChangeCursor(norm.Scope, norm.UserID, highWater)
	return page, nil
}

// PruneReadingStateTombstones physically removes soft-deleted reading_state
// tombstones older than cutoff in bounded batches using FOR UPDATE SKIP LOCKED.
func (s *Store) PruneReadingStateTombstones(ctx context.Context, cutoff time.Time, batchSize int) (int64, error) {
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
			`DELETE FROM `+s.readingState+`
WHERE (scope, user_id, content_id) IN (
	SELECT scope, user_id, content_id
	FROM `+s.readingState+`
	WHERE deleted_at IS NOT NULL AND deleted_at < $1
	ORDER BY deleted_at
	LIMIT $2
	FOR UPDATE SKIP LOCKED
)`,
			cutoff, batchSize,
		)
		if err != nil {
			return total, fmt.Errorf("behavior: prune reading state tombstones: %w", err)
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < int64(batchSize) {
			break
		}
	}
	return total, nil
}
