package clickhouse

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/open-rails/user-intelligence/activity"
)

// popularityTimeout bounds one popularity query; it fills a cache or serves a
// report, never a hot path without caching.
const popularityTimeout = 2 * time.Minute

// Popularity sums content_daily over a scope/site in one query, every window
// at once (or across all partitions when q.AllTime is true): each content's
// quality-weighted person-days, with days it was open only to tiers scaled by
// audience_daily to the site's active people. Each day is read at its newest
// generation.
func (st *Store) Popularity(ctx context.Context, scope string, q activity.PopularityQuery) ([]activity.ContentPopularity, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" || (!q.AllTime && len(q.Windows) == 0) {
		return nil, fmt.Errorf("clickhouse: popularity needs a scope and a window or all_time")
	}
	var first time.Time
	if !q.AllTime {
		first = q.Until
		for _, from := range q.Windows {
			if !from.Before(q.Until) {
				return nil, fmt.Errorf("clickhouse: popularity windows must start before they end")
			}
			if from.Before(first) {
				first = from
			}
		}
	}
	contentKinds := slices.Sorted(maps.Keys(q.Quality))
	if len(contentKinds) == 0 {
		return []activity.ContentPopularity{}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, popularityTimeout)
	defer cancel()

	dayStr := func(t time.Time) string { return t.UTC().Format(time.DateOnly) }
	var from, until string
	if !q.AllTime {
		from, until = dayStr(first), dayStr(q.Until)
	} else if !q.Until.IsZero() {
		until = dayStr(q.Until)
	}

	var keys []string
	var values []float64
	for _, kind := range contentKinds {
		for _, outcome := range slices.Sorted(maps.Keys(q.Quality[kind])) {
			keys = append(keys, kind+"|"+outcome)
			values = append(values, q.Quality[kind][outcome])
		}
	}

	var siteParts []string
	var siteArgs []any
	siteParts = append(siteParts, "tenant = ?")
	siteArgs = append(siteArgs, scope)
	if q.Domain != "" {
		siteParts = append(siteParts, "domain = ?")
		siteArgs = append(siteArgs, q.Domain)
	}
	if q.Language != "" {
		siteParts = append(siteParts, "language = ?")
		siteArgs = append(siteArgs, q.Language)
	}
	if !q.AllTime {
		siteParts = append(siteParts, "day >= toDate(?)", "day < toDate(?)")
		siteArgs = append(siteArgs, from, until)
	} else if until != "" {
		siteParts = append(siteParts, "day < toDate(?)")
		siteArgs = append(siteArgs, until)
	}
	site := strings.Join(siteParts, " AND ")

	newest := func(table string) (string, []any) {
		if !q.AllTime {
			return fmt.Sprintf("(day, generation) IN (SELECT day, max(generation) FROM %s.%s WHERE tenant = ? AND day >= toDate(?) AND day < toDate(?) GROUP BY day)", st.db, table),
				[]any{scope, from, until}
		}
		if until != "" {
			return fmt.Sprintf("(day, generation) IN (SELECT day, max(generation) FROM %s.%s WHERE tenant = ? AND day < toDate(?) GROUP BY day)", st.db, table),
				[]any{scope, until}
		}
		return fmt.Sprintf("(day, generation) IN (SELECT day, max(generation) FROM %s.%s WHERE tenant = ? GROUP BY day)", st.db, table),
			[]any{scope}
	}

	cdNewestSQL, cdNewestArgs := newest("content_daily")
	args := append([]any{keys, values, keys, values, keys, values}, siteArgs...)
	args = append(args, contentKinds)
	args = append(args, cdNewestArgs...)
	ctes := []string{fmt.Sprintf(`cd AS (SELECT content_kind, content_id, day, audience, class, people,
 transform(concat(content_kind, '|', reaction, ':', reason), ?, ?,
  transform(concat(content_kind, '|', reaction), ?, ?,
   transform(concat(content_kind, '|', class), ?, ?, 0.))) AS q
 FROM %s.content_daily WHERE %s AND content_kind IN ? AND %s)`, st.db, site, cdNewestSQL)}

	// in(w) keeps window w's days; window bounds are literals formatted by dayStr.
	in := func(w int, column string) string {
		if q.AllTime {
			return "1 = 1"
		}
		return fmt.Sprintf("%s >= toDate('%s')", column, dayStr(q.Windows[w]))
	}
	numSlots := len(q.Windows)
	if q.AllTime {
		numSlots = 1
	}
	columns := func(f func(w int) string) string {
		parts := make([]string, numSlots)
		for w := range numSlots {
			parts[w] = f(w)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}

	boosts, boostJoin := "", ""
	if len(q.Gated) > 0 {
		table, err := ext.NewTable("ui_gated_days",
			ext.Column("content_id", "String"),
			ext.Column("start", "Date"),
			ext.Column("stop", "Date"),
			ext.Column("tiers", "String"),
		)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: gated days: %w", err)
		}
		for _, g := range q.Gated {
			tiers := slices.Clone(g.Tiers)
			slices.Sort(tiers)
			if err := table.Append(g.ContentID, g.From.UTC(), g.Until.UTC(), strings.Join(tiers, ",")); err != nil {
				return nil, fmt.Errorf("clickhouse: gated days: %w", err)
			}
		}
		ctx = ch.Context(ctx, ch.WithExternalTable(table))
		audNewestSQL, audNewestArgs := newest("audience_daily")
		ctes = append(ctes,
			`gated AS (SELECT toUUID(content_id) AS content_id, start, stop, tiers FROM ui_gated_days)`,
			fmt.Sprintf(`aud AS (SELECT day, access, sum(people) AS people FROM %s.audience_daily WHERE %s AND %s GROUP BY day, access)`, st.db, site, audNewestSQL),
			`totals AS (SELECT day, sum(people) AS total FROM aud GROUP BY day)`,
			`eligible AS (SELECT t.tiers AS tiers, a.day AS day, sum(a.people) AS people FROM (SELECT DISTINCT tiers FROM gated) t CROSS JOIN aud a
 WHERE hasAny(splitByChar(',', a.access), splitByChar(',', t.tiers)) GROUP BY t.tiers, a.day)`,
			fmt.Sprintf(`boosts AS (SELECT content_kind, content_id, %s AS boost, %s AS audience_boost FROM (
 SELECT d.content_kind AS content_kind, d.content_id AS content_id, d.day AS day, d.s * (t.total / e.people - 1) AS extra, d.sa * (t.total / e.people - 1) AS audience_extra
 FROM (SELECT content_kind, content_id, day, sum(people * q) AS s, sumIf(people * q, audience) AS sa FROM cd WHERE content_id IN (SELECT content_id FROM gated) GROUP BY content_kind, content_id, day) d
 INNER JOIN gated g ON g.content_id = d.content_id
 INNER JOIN totals t ON t.day = d.day
 INNER JOIN eligible e ON e.tiers = g.tiers AND e.day = d.day
 WHERE d.day >= g.start AND d.day < g.stop AND e.people > 0)
 GROUP BY content_kind, content_id)`,
				columns(func(w int) string {
					if q.AllTime {
						return "sum(extra)"
					}
					return "sumIf(extra, " + in(w, "day") + ")"
				}),
				columns(func(w int) string {
					if q.AllTime {
						return "sum(audience_extra)"
					}
					return "sumIf(audience_extra, " + in(w, "day") + ")"
				}),
			),
		)
		args = append(args, siteArgs...)
		args = append(args, audNewestArgs...)
		boosts = ", b.boost, b.audience_boost"
		boostJoin = " LEFT JOIN boosts b ON b.content_kind = s.content_kind AND b.content_id = s.content_id"
	}

	strong := fmt.Sprintf("%g", q.Strong)
	scoreCol := func(w int) string {
		if q.AllTime {
			return "sum(people * q)"
		}
		return "sumIf(people * q, " + in(w, "day") + ")"
	}
	audCol := func(w int) string {
		if q.AllTime {
			return "sumIf(people * q, audience)"
		}
		return "sumIf(people * q, audience AND " + in(w, "day") + ")"
	}
	opensCol := func(w int) string {
		if q.AllTime {
			return "sumIf(people, class != '')"
		}
		return "sumIf(people, class != '' AND " + in(w, "day") + ")"
	}
	posCol := func(w int) string {
		if q.AllTime {
			return "sumIf(people, q >= " + strong + ")"
		}
		return "sumIf(people, q >= " + strong + " AND " + in(w, "day") + ")"
	}
	negCol := func(w int) string {
		if q.AllTime {
			return "sumIf(people, q <= -" + strong + ")"
		}
		return "sumIf(people, q <= -" + strong + " AND " + in(w, "day") + ")"
	}
	sql := fmt.Sprintf(`WITH %s
SELECT s.content_kind, toString(s.content_id), s.score, s.audience, s.opens, s.positive, s.negative%s FROM (
 SELECT content_kind, content_id,
  %s AS score, %s AS audience, %s AS opens, %s AS positive, %s AS negative
 FROM cd GROUP BY content_kind, content_id) s%s
SETTINGS max_execution_time = 120`, strings.Join(ctes, ",\n"), boosts,
		columns(scoreCol),
		columns(audCol),
		columns(opensCol),
		columns(posCol),
		columns(negCol),
		boostJoin)

	rows, err := st.conn.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: popularity: %w", err)
	}
	defer rows.Close()
	out := []activity.ContentPopularity{}
	for rows.Next() {
		var p activity.ContentPopularity
		dest := []any{&p.ContentKind, &p.ContentID, &p.Score, &p.Audience, &p.Opens, &p.Positive, &p.Negative}
		var boost, audienceBoost []float64
		if boosts != "" {
			dest = append(dest, &boost, &audienceBoost)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("clickhouse: popularity scan: %w", err)
		}
		for w := range boost {
			p.Score[w] += boost[w]
			p.Audience[w] += audienceBoost[w]
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// LiveDays returns the number of days in [from, at] that a content item was
// live by at: whole past UTC days plus today's elapsed fraction (at least one
// hour), ported verbatim from contentkit v0.158.0's trending normalization.
func LiveDays(liveFrom, from, at time.Time) float64 {
	today := utcDay(at)
	start := utcDay(from)
	if !liveFrom.IsZero() {
		if lf := utcDay(liveFrom); lf.After(start) {
			start = lf
		}
	}
	days := 0.0
	if start.Before(today) {
		days = today.Sub(start).Hours() / 24
	}
	return days + max(at.UTC().Sub(today).Hours()/24, 1.0/24)
}

// TrendingScore normalizes a window's raw popularity score by LiveDays so
// newly-published items compete fairly against older items in trending lists.
func TrendingScore(score float64, liveFrom, from, at time.Time) float64 {
	return score / LiveDays(liveFrom, from, at)
}
