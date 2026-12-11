package clickhouse

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
)

const zeroUUID = "toUUID('00000000-0000-0000-0000-000000000000')"

// outcomeSQL is the parameterized query giving each person × content × day
// (× site when bySite) its outcome.
//
// Pace guard: tracks the day's starting position (day_start) when multiple
// progress ticks with current > 0 exist so Day-2 resume (e.g. page 80->100) and
// intro-skipping only require active time for actual advancement
// (greatest(toInt64(furthest) - toInt64(day_start), 1)), while single-beacon
// fast-flips/fast-seeks and legacy current=0 rows remain guarded against
// furthest.
//
// Reaction independence: tracks reaction (like/dislike), favorite, and hide
// independently via separate argMaxIf states and resolves priority cleanly:
// hidden > favorite > dislike > like.
func (st *Store) outcomeSQL(bySite bool, where string) string {
	return st.outcomeSQLWithExprs(bySite, false, where, "?", "?", "?", "?", "?")
}

func (st *Store) outcomeSQLWithExprs(bySite, withHideMeta bool, where, secondTimeExpr, pageTimeExpr, completeFracExpr, bounceActiveExpr, goodFracExpr string) string {
	site, siteCols := "", ""
	if bySite {
		site, siteCols = ", a.domain AS domain, a.language AS language", ", domain, language"
	}
	hideOuter, hideInner := "", ""
	if withHideMeta {
		hideOuter = `, has_hide, last_hide_ts, last_hide_on, max_ts`
		hideInner = `,
  toBool(countIf(a.action = 'hide') > 0) AS has_hide,
  maxIf(a.ts, a.action = 'hide') AS last_hide_ts,
  toBool(argMaxIf(a.value, a.ts, a.action = 'hide') = 1) AS last_hide_on,
  max(a.ts) AS max_ts`
	}
	return `SELECT person, day, content_id, content_kind` + siteCols + `, first_at, last_at, opened, has_progress, active_ms, furthest, position, length, unit,
 multiIf(last_hide.1 = 1, 'hidden', last_fav = 1, 'favorite', last_react.1 = -1, 'dislike', last_react.1 = 1, 'like', '') AS reaction,
 multiIf(last_hide.1 = 1, last_hide.2, last_fav = 1, '', last_react.1 = -1, last_react.2, last_react.1 = 1, last_react.2, '') AS reason,
 toBool(toFloat64(active_ms) >= toFloat64(greatest(toInt64(furthest) - toInt64(day_start), 1)) * if(unit = 'second', ` + secondTimeExpr + `, ` + pageTimeExpr + `)) AS paced,
 multiIf(NOT opened AND NOT has_progress, '',
  paced AND length > 0 AND if(unit = 'second', furthest >= length * ` + completeFracExpr + `, furthest >= length), 'complete',
  reaction = '' AND active_ms < ` + bounceActiveExpr + ` AND (unit = 'second' OR furthest <= 1), 'bounce',
  paced AND length > 0 AND furthest >= length * ` + goodFracExpr + `, 'good',
  'neutral') AS class` + hideOuter + `
FROM (SELECT if(l.account = ` + zeroUUID + `, a.subject, l.account) AS person, toDate(a.ts) AS day, a.content_id AS content_id,
  any(a.content_kind) AS content_kind` + site + `,
  minIf(a.ts, a.action IN ('open', 'progress')) AS first_at, maxIf(a.ts, a.action IN ('open', 'progress')) AS last_at,
  toBool(countIf(a.action = 'open') > 0) AS opened, toBool(countIf(a.action = 'progress') > 0) AS has_progress,
  sumIf(toUInt64(a.active_ms), a.action = 'progress') AS active_ms, maxIf(a.furthest, a.action = 'progress') AS furthest,
  if(countIf(a.action = 'progress' AND a.current > 0) > 1, minIf(a.current, a.action = 'progress' AND a.current > 0), toUInt32(0)) AS day_start,
  argMaxIf(a.current, a.ts, a.action = 'progress' AND a.current > 0) AS position, maxIf(a.length, a.action = 'progress') AS length,
  anyIf(a.unit, a.action = 'progress') AS unit,
  argMaxIf(tuple(a.value, toString(a.reason)), a.ts, a.action = 'reaction') AS last_react,
  argMaxIf(a.value, a.ts, a.action = 'favorite') AS last_fav,
  argMaxIf(tuple(a.value, toString(a.reason)), a.ts, a.action = 'hide') AS last_hide` + hideInner + `
 FROM ` + st.db + `.activity AS a LEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject
 WHERE a.tenant = ? AND a.action IN ('open', 'progress', 'reaction', 'favorite', 'hide') AND a.content_id != ` + zeroUUID + `
  AND ` + st.notErased("a.subject") + ` AND ` + where + `
 GROUP BY person, day, content_id` + siteCols + `)`
}

func kindThresholdExpr(kinds []string, byKind map[string]activity.Thresholds, base activity.Thresholds, pick func(activity.Thresholds) any) (string, []any) {
	if len(kinds) == 0 {
		return "?", []any{pick(base)}
	}
	var b strings.Builder
	args := make([]any, 0, len(kinds)*2+1)
	b.WriteString("multiIf(")
	for _, k := range kinds {
		b.WriteString("content_kind = ?, ?, ")
		args = append(args, k, pick(byKind[k].WithDefaults()))
	}
	b.WriteString("?)")
	args = append(args, pick(base))
	return b.String(), args
}

func (st *Store) outcomeSQLWithKinds(bySite bool, where, scope string, base activity.Thresholds, byKind map[string]activity.Thresholds) (string, []any) {
	return st.outcomeSQLWithKindsMeta(bySite, false, where, scope, base, byKind)
}

func (st *Store) outcomeSQLWithKindsMeta(bySite, withHideMeta bool, where, scope string, base activity.Thresholds, byKind map[string]activity.Thresholds) (string, []any) {
	base = base.WithDefaults()
	if len(byKind) == 0 {
		return st.outcomeSQLWithExprs(bySite, withHideMeta, where, "?", "?", "?", "?", "?"), outcomeArgs(base, scope)
	}
	kinds := make([]string, 0, len(byKind))
	for k := range byKind {
		if strings.TrimSpace(k) != "" {
			kinds = append(kinds, k)
		}
	}
	if len(kinds) == 0 {
		return st.outcomeSQLWithExprs(bySite, withHideMeta, where, "?", "?", "?", "?", "?"), outcomeArgs(base, scope)
	}
	slices.Sort(kinds)

	secExpr, secArgs := kindThresholdExpr(kinds, byKind, base, func(t activity.Thresholds) any { return t.SecondTime.Seconds() * 1000 })
	pageExpr, pageArgs := kindThresholdExpr(kinds, byKind, base, func(t activity.Thresholds) any { return t.PageTime.Seconds() * 1000 })
	compExpr, compArgs := kindThresholdExpr(kinds, byKind, base, func(t activity.Thresholds) any { return t.CompleteFraction })
	bounceExpr, bounceArgs := kindThresholdExpr(kinds, byKind, base, func(t activity.Thresholds) any { return t.BounceActive.Milliseconds() })
	goodExpr, goodArgs := kindThresholdExpr(kinds, byKind, base, func(t activity.Thresholds) any { return t.GoodFraction })

	args := make([]any, 0, len(secArgs)+len(pageArgs)+len(compArgs)+len(bounceArgs)+len(goodArgs)+2)
	args = append(args, secArgs...)
	args = append(args, pageArgs...)
	args = append(args, compArgs...)
	args = append(args, bounceArgs...)
	args = append(args, goodArgs...)
	args = append(args, scope, scope)

	return st.outcomeSQLWithExprs(bySite, withHideMeta, where, secExpr, pageExpr, compExpr, bounceExpr, goodExpr), args
}

// outcomeArgs are outcomeSQL's leading binds: the thresholds, then the tenant
// scope twice (activity and its erasure filter).
func outcomeArgs(t activity.Thresholds, scope string) []any {
	return []any{
		t.SecondTime.Seconds() * 1000,
		t.PageTime.Seconds() * 1000,
		t.CompleteFraction,
		t.BounceActive.Milliseconds(),
		t.GoodFraction,
		scope,
		scope,
	}
}

// withLinks attaches external tables ui_links, optional ui_subjects (when not
// nil), and optional ui_polarizing + ui_audience to ctx.
func withLinks(ctx context.Context, links []activity.Link, subjects []uuid.UUID, audience ...activity.Audience) (context.Context, error) {
	table, err := ext.NewTable("ui_links", ext.Column("anonymous", "UUID"), ext.Column("account", "UUID"))
	if err != nil {
		return nil, err
	}
	for _, l := range links {
		if err := table.Append(l.Anonymous, l.Account); err != nil {
			return nil, err
		}
	}
	tables := []*ext.Table{table}
	if subjects != nil {
		s, err := ext.NewTable("ui_subjects", ext.Column("subject", "UUID"))
		if err != nil {
			return nil, err
		}
		for _, id := range subjects {
			if err := s.Append(id); err != nil {
				return nil, err
			}
		}
		tables = append(tables, s)
	}
	for _, a := range audience {
		polarizing, err := ext.NewTable("ui_polarizing", ext.Column("content_id", "UUID"))
		if err != nil {
			return nil, err
		}
		for _, id := range a.Polarizing {
			if err := polarizing.Append(id); err != nil {
				return nil, err
			}
		}
		in, err := ext.NewTable("ui_audience", ext.Column("person", "UUID"), ext.Column("content_id", "UUID"))
		if err != nil {
			return nil, err
		}
		for _, p := range a.In {
			if err := in.Append(p.Person, p.ContentID); err != nil {
				return nil, err
			}
		}
		tables = append(tables, polarizing, in)
	}
	return ch.Context(ctx, ch.WithExternalTable(tables...)), nil
}

// Outcomes computes the outcomes of subjects' contents on the UTC days in
// [from, to); links fold anonymous subjects into their accounts.
func (st *Store) Outcomes(ctx context.Context, scope string, t activity.Thresholds, subjects []uuid.UUID, links []activity.Link, from, to time.Time) ([]activity.Outcome, error) {
	return st.OutcomesWithQuery(ctx, activity.OutcomesQuery{
		Scope:      scope,
		Thresholds: t,
		Subjects:   subjects,
		Links:      links,
		From:       from,
		To:         to,
	})
}

// OutcomesWithQuery computes person × content × day outcomes with optional
// per-kind Thresholds overrides.
func (st *Store) OutcomesWithQuery(ctx context.Context, q activity.OutcomesQuery) ([]activity.Outcome, error) {
	if len(q.Subjects) == 0 {
		return nil, nil
	}
	ctx, err := withLinks(ctx, q.Links, q.Subjects)
	if err != nil {
		return nil, err
	}
	sqlQuery, args := st.outcomeSQLWithKinds(false, "a.ts >= ? AND a.ts < ? AND a.subject IN (SELECT subject FROM ui_subjects)", q.Scope, q.Thresholds, q.KindThresholds)
	rows, err := st.conn.Query(ctx, sqlQuery, append(args, q.From.UTC(), q.To.UTC())...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: outcomes: %w", err)
	}
	defer rows.Close()
	var out []activity.Outcome
	for rows.Next() {
		var o activity.Outcome
		var opened, paced bool
		if err := rows.Scan(&o.Person, &o.Day, &o.ContentID, &o.ContentKind, &o.FirstAt, &o.LastAt, &opened, &o.HasProgress, &o.ActiveMS,
			&o.Furthest, &o.Position, &o.Length, &o.Unit, &o.Reaction, &o.Reason, &paced, &o.Class); err != nil {
			return nil, fmt.Errorf("clickhouse: outcomes scan: %w", err)
		}
		if !opened && !o.HasProgress {
			o.FirstAt, o.LastAt = time.Time{}, time.Time{}
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// outcomesWithExclusions executes one ClickHouse scan over activity returning
// both person × content × day outcomes and exact cross-day seen/hidden
// exclusion sets (resolving cross-day hide -> unhide identically to
// SubjectExclusions).
func (st *Store) outcomesWithExclusions(
	ctx context.Context,
	q activity.OutcomesQuery,
	wantSeen, wantHidden bool,
	limit int,
) (outcomes []activity.Outcome, seen map[uuid.UUID]struct{}, hidden map[uuid.UUID]struct{}, err error) {
	if len(q.Subjects) == 0 {
		return nil, nil, nil, nil
	}
	if !wantSeen && !wantHidden {
		out, oerr := st.OutcomesWithQuery(ctx, q)
		return out, nil, nil, oerr
	}
	if limit <= 0 || limit > MaxExcludedContentIDs {
		limit = MaxExcludedContentIDs
	}

	ctx, err = withLinks(ctx, q.Links, q.Subjects)
	if err != nil {
		return nil, nil, nil, err
	}
	sqlQuery, args := st.outcomeSQLWithKindsMeta(false, true, "a.ts >= ? AND a.ts < ? AND a.subject IN (SELECT subject FROM ui_subjects)", q.Scope, q.Thresholds, q.KindThresholds)
	rows, err := st.conn.Query(ctx, sqlQuery, append(args, q.From.UTC(), q.To.UTC())...)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("clickhouse: outcomes with exclusions: %w", err)
	}
	defer rows.Close()

	type exclState struct {
		seen        bool
		hasHide     bool
		lastHideTS  time.Time
		lastHideOn  bool
		maxTS       time.Time
	}
	states := make(map[uuid.UUID]*exclState)

	for rows.Next() {
		var o activity.Outcome
		var opened, paced bool
		var hasHide, lastHideOn bool
		var lastHideTS, maxTS time.Time
		if err := rows.Scan(
			&o.Person, &o.Day, &o.ContentID, &o.ContentKind, &o.FirstAt, &o.LastAt,
			&opened, &o.HasProgress, &o.ActiveMS, &o.Furthest, &o.Position, &o.Length,
			&o.Unit, &o.Reaction, &o.Reason, &paced, &o.Class,
			&hasHide, &lastHideTS, &lastHideOn, &maxTS,
		); err != nil {
			return nil, nil, nil, fmt.Errorf("clickhouse: outcomes with exclusions scan: %w", err)
		}
		if !opened && !o.HasProgress {
			o.FirstAt, o.LastAt = time.Time{}, time.Time{}
		}
		outcomes = append(outcomes, o)

		stEntry := states[o.ContentID]
		if stEntry == nil {
			stEntry = &exclState{}
			states[o.ContentID] = stEntry
		}
		if opened || o.HasProgress {
			stEntry.seen = true
		}
		if hasHide && (!stEntry.hasHide || lastHideTS.After(stEntry.lastHideTS)) {
			stEntry.hasHide = true
			stEntry.lastHideTS = lastHideTS
			stEntry.lastHideOn = lastHideOn
		}
		if maxTS.After(stEntry.maxTS) {
			stEntry.maxTS = maxTS
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, err
	}

	type exclItem struct {
		cid    uuid.UUID
		seen   bool
		hidden bool
		maxTS  time.Time
	}
	matched := make([]exclItem, 0, len(states))
	for cid, s := range states {
		isSeen := wantSeen && s.seen
		isHidden := wantHidden && s.hasHide && s.lastHideOn
		if !isSeen && !isHidden {
			continue
		}
		matched = append(matched, exclItem{cid: cid, seen: isSeen, hidden: isHidden, maxTS: s.maxTS})
	}
	if len(matched) > limit {
		slices.SortFunc(matched, func(a, b exclItem) int {
			if a.maxTS.After(b.maxTS) {
				return -1
			}
			if a.maxTS.Before(b.maxTS) {
				return 1
			}
			return strings.Compare(a.cid.String(), b.cid.String())
		})
		matched = matched[:limit]
	}
	if wantSeen {
		seen = make(map[uuid.UUID]struct{}, len(matched))
	}
	if wantHidden {
		hidden = make(map[uuid.UUID]struct{}, len(matched))
	}
	for _, m := range matched {
		if m.seen {
			seen[m.cid] = struct{}{}
		}
		if m.hidden {
			hidden[m.cid] = struct{}{}
		}
	}
	return outcomes, seen, hidden, nil
}

// Timeline returns every row of subjects in [from, to), per person in time
// order, with links applied: the gaps between them mark sessions.
func (st *Store) Timeline(ctx context.Context, scope string, subjects []uuid.UUID, links []activity.Link, from, to time.Time) ([]activity.Event, error) {
	if len(subjects) == 0 {
		return nil, nil
	}
	ctx, err := withLinks(ctx, links, subjects)
	if err != nil {
		return nil, err
	}
	rows, err := st.conn.Query(ctx, `SELECT if(l.account = `+zeroUUID+`, a.subject, l.account) AS person, a.ts, toString(a.action), a.content_id, a.query, a.utc_offset, toString(a.surface)
 FROM `+st.db+`.activity AS a LEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject
 WHERE a.tenant = ? AND a.ts >= ? AND a.ts < ? AND a.subject IN (SELECT subject FROM ui_subjects) AND `+st.notErased("a.subject")+`
 ORDER BY person, a.ts`, scope, from.UTC(), to.UTC(), scope)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: timeline: %w", err)
	}
	defer rows.Close()
	var out []activity.Event
	for rows.Next() {
		var e activity.Event
		if err := rows.Scan(&e.Person, &e.At, &e.Action, &e.ContentID, &e.Query, &e.UTCOffset, &e.Surface); err != nil {
			return nil, fmt.Errorf("clickhouse: timeline scan: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Touched lists the subjects and days with rows ingested at or after since
// (all of them when since is zero) and the newest ingestion time.
func (st *Store) Touched(ctx context.Context, scope string, since time.Time) ([]activity.SubjectDay, time.Time, error) {
	where, args := "tenant = ?", []any{scope}
	if !since.IsZero() {
		where, args = where+" AND ingested_at >= ? AND ts >= ?", append(args, since.UTC(), since.Add(-48*time.Hour).UTC())
	}
	rows, err := st.conn.Query(ctx, `SELECT subject, toDate(ts) AS day, max(ts), max(ingested_at) FROM `+st.db+`.activity
 WHERE `+where+` AND `+st.notErased("subject")+` GROUP BY subject, day`, append(args, scope)...)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("clickhouse: touched subjects: %w", err)
	}
	defer rows.Close()
	var out []activity.SubjectDay
	var newest time.Time
	for rows.Next() {
		var s activity.SubjectDay
		var ingested time.Time
		if err := rows.Scan(&s.Subject, &s.Day, &s.Last, &ingested); err != nil {
			return nil, time.Time{}, err
		}
		if ingested.After(newest) {
			newest = ingested
		}
		out = append(out, s)
	}
	return out, newest, rows.Err()
}

// ActiveSubjects lists the subjects with rows on the UTC day containing day.
func (st *Store) ActiveSubjects(ctx context.Context, scope string, day time.Time) ([]uuid.UUID, error) {
	from := utcDay(day)
	rows, err := st.conn.Query(ctx, `SELECT DISTINCT subject FROM `+st.db+`.activity WHERE tenant = ? AND ts >= ? AND ts < ?`,
		scope, from, from.AddDate(0, 0, 1))
	if err != nil {
		return nil, fmt.Errorf("clickhouse: active subjects: %w", err)
	}
	defer rows.Close()
	var out []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}
