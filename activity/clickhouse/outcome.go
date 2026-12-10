package clickhouse

import (
	"context"
	"fmt"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
)

const zeroUUID = "toUUID('00000000-0000-0000-0000-000000000000')"

// outcomeSQL is the parameterized query giving each person × content × day
// (× site when bySite) its outcome (ported verbatim from contentkit v0.158.0).
// where filters activity rows aliased a; its binds follow the thresholds and
// the tenant scope.
func (st *Store) outcomeSQL(bySite bool, where string) string {
	site, siteCols := "", ""
	if bySite {
		site, siteCols = ", a.domain AS domain, a.language AS language", ", domain, language"
	}
	return `SELECT person, day, content_id, content_kind` + siteCols + `, first_at, last_at, opened, has_progress, active_ms, furthest, position, length, unit,
 multiIf(last_reaction.1 = 'reaction' AND last_reaction.2 = 1, 'like', last_reaction.1 = 'reaction' AND last_reaction.2 = -1, 'dislike',
  last_reaction.1 = 'favorite' AND last_reaction.2 = 1, 'favorite', last_reaction.1 = 'hide' AND last_reaction.2 = 1, 'hidden', '') AS reaction,
 if(reaction = '', '', last_reaction.3) AS reason,
 toBool(toFloat64(active_ms) >= toFloat64(furthest) * if(unit = 'second', ?, ?)) AS paced,
 multiIf(NOT opened AND NOT has_progress, '',
  paced AND length > 0 AND if(unit = 'second', furthest >= length * ?, furthest >= length), 'complete',
  reaction = '' AND active_ms < ? AND (unit = 'second' OR furthest <= 1), 'bounce',
  paced AND length > 0 AND furthest >= length * ?, 'good',
  'neutral') AS class
FROM (SELECT if(l.account = ` + zeroUUID + `, a.subject, l.account) AS person, toDate(a.ts) AS day, a.content_id AS content_id,
  any(a.content_kind) AS content_kind` + site + `,
  minIf(a.ts, a.action IN ('open', 'progress')) AS first_at, maxIf(a.ts, a.action IN ('open', 'progress')) AS last_at,
  toBool(countIf(a.action = 'open') > 0) AS opened, toBool(countIf(a.action = 'progress') > 0) AS has_progress,
  sumIf(toUInt64(a.active_ms), a.action = 'progress') AS active_ms, maxIf(a.furthest, a.action = 'progress') AS furthest,
  argMaxIf(a.current, a.ts, a.action = 'progress' AND a.current > 0) AS position, maxIf(a.length, a.action = 'progress') AS length,
  anyIf(a.unit, a.action = 'progress') AS unit,
  argMaxIf(tuple(toString(a.action), a.value, toString(a.reason)), a.ts, a.action IN ('reaction', 'favorite', 'hide')) AS last_reaction
 FROM ` + st.db + `.activity AS a LEFT ANY JOIN ui_links AS l ON l.anonymous = a.subject
 WHERE a.tenant = ? AND a.action IN ('open', 'progress', 'reaction', 'favorite', 'hide') AND a.content_id != ` + zeroUUID + `
  AND ` + st.notErased("a.subject") + ` AND ` + where + `
 GROUP BY person, day, content_id` + siteCols + `)`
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
	if len(subjects) == 0 {
		return nil, nil
	}
	ctx, err := withLinks(ctx, links, subjects)
	if err != nil {
		return nil, err
	}
	q := st.outcomeSQL(false, "a.ts >= ? AND a.ts < ? AND a.subject IN (SELECT subject FROM ui_subjects)")
	rows, err := st.conn.Query(ctx, q, append(outcomeArgs(t, scope), from.UTC(), to.UTC())...)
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
