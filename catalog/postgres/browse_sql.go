package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/catalog"
)

const maxBrowseRandomSeedBytes = 128

func validateBrowseQuery(q catalog.BrowseQuery, allowZeroLimit bool) (catalog.BrowseQuery, error) {
	limitForFilter := q.Limit
	if allowZeroLimit && limitForFilter == 0 {
		limitForFilter = catalog.DefaultListLimit
	}
	lf, err := catalog.ValidateListFilter(catalog.ListFilter{
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		Filter:             q.Filter,
		Limit:              limitForFilter,
	})
	if err != nil {
		return catalog.BrowseQuery{}, err
	}
	q.System = lf.System
	q.Type = lf.Type
	q.Tags = lf.Tags
	q.Creators = lf.Creators
	q.Language = lf.Language
	q.AllowedAccessTiers = lf.AllowedAccessTiers
	q.Country = lf.Country
	q.Filter = lf.Filter
	if allowZeroLimit && q.Limit == 0 {
		q.Limit = 0
	} else {
		q.Limit = lf.Limit
	}

	if q.Offset < 0 || q.Offset > catalog.MaxOffset {
		return catalog.BrowseQuery{}, fmt.Errorf("%w: offset must be 0-%d", catalog.ErrInvalid, catalog.MaxOffset)
	}

	if len(q.ExcludeIDs) > catalog.MaxBrowseExcludeIDs {
		return catalog.BrowseQuery{}, fmt.Errorf("%w: exclude_ids exceeds %d entries", catalog.ErrInvalid, catalog.MaxBrowseExcludeIDs)
	}
	if len(q.ExcludeIDs) > 0 {
		clean := make([]string, 0, len(q.ExcludeIDs))
		seen := make(map[string]struct{}, len(q.ExcludeIDs))
		for _, raw := range q.ExcludeIDs {
			id := strings.TrimSpace(raw)
			if id == "" {
				continue
			}
			if len(id) > catalog.MaxIDBytes || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
				return catalog.BrowseQuery{}, fmt.Errorf("%w: invalid exclude_id", catalog.ErrInvalid)
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			clean = append(clean, id)
		}
		q.ExcludeIDs = clean
	}

	q.Sort = strings.TrimSpace(q.Sort)
	if q.Sort == "" {
		q.Sort = "newest"
	}
	if _, _, err := parseBrowseSort(q.Sort); err != nil {
		return catalog.BrowseQuery{}, err
	}

	q.RandomSeed = strings.TrimSpace(q.RandomSeed)
	if len(q.RandomSeed) > maxBrowseRandomSeedBytes || !utf8.ValidString(q.RandomSeed) || strings.ContainsRune(q.RandomSeed, 0) {
		return catalog.BrowseQuery{}, fmt.Errorf("%w: random_seed must be <= %d valid UTF-8 bytes without NUL", catalog.ErrInvalid, maxBrowseRandomSeedBytes)
	}

	facets, err := catalog.ValidateFacetsRequested(q.FacetsRequested)
	if err != nil {
		return catalog.BrowseQuery{}, err
	}
	q.FacetsRequested = facets
	return q, nil
}

func parseBrowseSort(sortMode string) (numericKey string, numericDesc bool, err error) {
	switch sortMode {
	case "newest", "oldest", "title", "random":
		return "", false, nil
	}
	if strings.HasPrefix(sortMode, "numeric:") {
		parts := strings.Split(sortMode, ":")
		if len(parts) == 3 && catalog.ValidKey(parts[1]) && (parts[2] == "asc" || parts[2] == "desc") {
			return parts[1], parts[2] == "desc", nil
		}
	}
	return "", false, fmt.Errorf("%w: unsupported browse sort %q", catalog.ErrInvalid, sortMode)
}

type sqlArgs struct {
	values []any
}

func (a *sqlArgs) add(v any) string {
	a.values = append(a.values, v)
	return "$" + strconv.Itoa(len(a.values))
}

func buildBrowseWhere(scope string, q catalog.BrowseQuery) (string, *sqlArgs, error) {
	a := &sqlArgs{values: []any{scope}}
	where := `scope = $1 AND active = true`
	if q.System != "" {
		where += ` AND system = ` + a.add(q.System)
	}
	if q.Type != "" {
		where += ` AND kind = ` + a.add(q.Type)
	}
	if len(q.Tags) > 0 {
		where += ` AND tags @> ` + a.add(q.Tags) + `::text[]`
	}
	if len(q.Creators) > 0 {
		where += ` AND creators && ` + a.add(q.Creators) + `::text[]`
	}
	if q.Language != "" {
		where += ` AND language = ` + a.add(q.Language)
	}
	if len(q.AllowedAccessTiers) > 0 {
		where += ` AND (cardinality(access_tiers) = 0 OR access_tiers && ` + a.add(q.AllowedAccessTiers) + `::text[])`
	}
	if q.Country != "" {
		where += ` AND NOT (` + a.add(q.Country) + ` = ANY(blocked_countries))`
	}
	if len(q.ExcludeIDs) > 0 {
		where += ` AND NOT (id = ANY(` + a.add(q.ExcludeIDs) + `::text[]))`
	}
	if q.Filter != nil {
		filterSQL, ferr := compileFilterSQL(q.Filter, a.add)
		if ferr != nil {
			return "", nil, ferr
		}
		where += ` AND ` + filterSQL
	}
	return where, a, nil
}

func buildBrowseOrderSQL(sortMode, randomSeed string, arg func(any) string) (string, error) {
	switch sortMode {
	case "newest":
		return `published_at DESC NULLS LAST, updated_at DESC, system ASC, kind ASC, id ASC`, nil
	case "oldest":
		return `published_at ASC NULLS LAST, updated_at ASC, system ASC, kind ASC, id ASC`, nil
	case "title":
		return `norm_title ASC, system ASC, kind ASC, id ASC`, nil
	case "random":
		if randomSeed != "" {
			seedArg := arg(randomSeed)
			return `md5(` + seedArg + `::text || ':' || system || ':' || kind || ':' || id) ASC`, nil
		}
		return `random()`, nil
	default:
		key, desc, err := parseBrowseSort(sortMode)
		if err != nil {
			return "", err
		}
		keyArg := arg(key)
		dir := "ASC"
		if desc {
			dir = "DESC"
		}
		expr := `(CASE WHEN numeric_facets ? ` + keyArg +
			` AND jsonb_typeof(numeric_facets -> ` + keyArg + `) = 'number'` +
			` THEN (numeric_facets ->> ` + keyArg + `)::double precision ELSE NULL END)`
		return expr + ` ` + dir + ` NULLS LAST, published_at DESC NULLS LAST, updated_at DESC, system ASC, kind ASC, id ASC`, nil
	}
}

func (s *Store) beginReadOnlyDiscoveryTx(ctx context.Context) (pgx.Tx, error) {
	tx, err := s.readPool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("catalog: begin discovery tx: %w", err)
	}
	timeoutMS := defaultSearchStatementTimeoutMS
	if deadline, ok := ctx.Deadline(); ok {
		rem := int(time.Until(deadline).Milliseconds())
		if rem <= 0 {
			_ = tx.Rollback(ctx)
			return nil, context.DeadlineExceeded
		}
		if rem < timeoutMS {
			timeoutMS = rem
		}
	}
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = "+strconv.Itoa(timeoutMS)); err != nil {
		_ = tx.Rollback(ctx)
		return nil, fmt.Errorf("catalog: set discovery timeout: %w", err)
	}
	return tx, nil
}

func (s *Store) queryFacetCountsTx(ctx context.Context, tx pgx.Tx, scope string, q catalog.BrowseQuery) (map[string][]catalog.FacetCount, error) {
	if len(q.FacetsRequested) == 0 {
		return nil, nil
	}
	out := make(map[string][]catalog.FacetCount, len(q.FacetsRequested))
	for _, k := range q.FacetsRequested {
		out[k] = []catalog.FacetCount{}
	}

	where, args, err := buildBrowseWhere(scope, q)
	if err != nil {
		return nil, err
	}

	branches := make([]string, 0, len(q.FacetsRequested))
	for _, k := range q.FacetsRequested {
		switch k {
		case "tags":
			branches = append(branches, `SELECT 'tags'::text AS facet_key, val, COUNT(*)::int AS cnt FROM base, LATERAL unnest(base.tags) AS val WHERE val <> '' GROUP BY val`)
		case "creators":
			branches = append(branches, `SELECT 'creators'::text AS facet_key, val, COUNT(*)::int AS cnt FROM base, LATERAL unnest(base.creators) AS val WHERE val <> '' GROUP BY val`)
		case "language":
			branches = append(branches, `SELECT 'language'::text AS facet_key, base.language AS val, COUNT(*)::int AS cnt FROM base WHERE base.language <> '' GROUP BY base.language`)
		case "kind":
			branches = append(branches, `SELECT 'kind'::text AS facet_key, base.kind AS val, COUNT(*)::int AS cnt FROM base WHERE base.kind <> '' GROUP BY base.kind`)
		default:
			keyArg := args.add(k)
			branches = append(branches,
				`SELECT `+keyArg+`::text AS facet_key, val, COUNT(*)::int AS cnt FROM base, `+
					`LATERAL jsonb_array_elements_text(CASE WHEN base.facets ? `+keyArg+` AND jsonb_typeof(base.facets -> `+keyArg+`) = 'array' THEN base.facets -> `+keyArg+` ELSE '[]'::jsonb END) AS val `+
					`WHERE val <> '' GROUP BY val`,
			)
		}
	}
	maxBucketsArg := args.add(catalog.MaxFacetCountBuckets)

	matHint := ""
	if len(branches) > 1 {
		matHint = "MATERIALIZED "
	}
	sql := `WITH base AS ` + matHint + `(SELECT kind, language, tags, creators, facets FROM ` + s.items + ` WHERE ` + where + `),
unioned AS (` + strings.Join(branches, ` UNION ALL `) + `),
ranked AS (
	SELECT facet_key, val, cnt,
		ROW_NUMBER() OVER (PARTITION BY facet_key ORDER BY cnt DESC, val ASC) AS rn
	FROM unioned
)
SELECT facet_key, val, cnt
FROM ranked
WHERE rn <= ` + maxBucketsArg + `
ORDER BY facet_key ASC, cnt DESC, val ASC`

	rows, err := tx.Query(ctx, sql, args.values...)
	if err != nil {
		return nil, fmt.Errorf("catalog: facet counts: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var key, val string
		var cnt int
		if err := rows.Scan(&key, &val, &cnt); err != nil {
			return nil, fmt.Errorf("catalog: scan facet count: %w", err)
		}
		out[key] = append(out[key], catalog.FacetCount{Value: val, Count: cnt})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("catalog: iterate facet counts: %w", err)
	}
	return out, nil
}

// Browse executes a SQL-backed catalog browse inside a single read-only
// PostgreSQL transaction, returning the requested page, exact filtered Total,
// and optional single-query FacetCounts.
func (s *Store) Browse(ctx context.Context, scope string, q catalog.BrowseQuery) (catalog.BrowseResult, error) {
	res := catalog.BrowseResult{Items: []catalog.Item{}}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return res, err
	}
	q, err = validateBrowseQuery(q, false)
	if err != nil {
		return res, err
	}

	tx, err := s.beginReadOnlyDiscoveryTx(ctx)
	if err != nil {
		return res, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	countWhere, countArgs, err := buildBrowseWhere(scope, q)
	if err != nil {
		return res, err
	}
	var total int
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM `+s.items+` WHERE `+countWhere, countArgs.values...).Scan(&total); err != nil {
		return res, fmt.Errorf("catalog: browse count: %w", err)
	}
	res.Total = total

	if total == 0 {
		if len(q.FacetsRequested) > 0 {
			res.FacetCounts = make(map[string][]catalog.FacetCount, len(q.FacetsRequested))
			for _, k := range q.FacetsRequested {
				res.FacetCounts[k] = []catalog.FacetCount{}
			}
		}
		return res, nil
	}

	if q.Offset < total {
		itemWhere, itemArgs, err := buildBrowseWhere(scope, q)
		if err != nil {
			return res, err
		}
		orderSQL, err := buildBrowseOrderSQL(q.Sort, q.RandomSeed, itemArgs.add)
		if err != nil {
			return res, err
		}
		limArg := itemArgs.add(q.Limit)
		offArg := itemArgs.add(q.Offset)
		rows, err := tx.Query(ctx,
			`SELECT `+itemColumns+` FROM `+s.items+` WHERE `+itemWhere+` ORDER BY `+orderSQL+` LIMIT `+limArg+` OFFSET `+offArg,
			itemArgs.values...,
		)
		if err != nil {
			return res, fmt.Errorf("catalog: browse items: %w", err)
		}
		items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (catalog.Item, error) {
			return scanItem(row)
		})
		if err != nil {
			return res, fmt.Errorf("catalog: browse scan: %w", err)
		}
		if items == nil {
			items = []catalog.Item{}
		}
		res.Items = items
	}

	if len(q.FacetsRequested) > 0 {
		fc, err := s.queryFacetCountsTx(ctx, tx, scope, q)
		if err != nil {
			return res, err
		}
		res.FacetCounts = fc
	}
	return res, nil
}

// CountAndFacets computes exact filtered Total and optional single-query
// FacetCounts inside a single read-only PostgreSQL transaction without scanning
// catalog items into Go RAM.
func (s *Store) CountAndFacets(ctx context.Context, scope string, q catalog.BrowseQuery) (int, map[string][]catalog.FacetCount, error) {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return 0, nil, err
	}
	q, err = validateBrowseQuery(q, true)
	if err != nil {
		return 0, nil, err
	}

	tx, err := s.beginReadOnlyDiscoveryTx(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	countWhere, countArgs, err := buildBrowseWhere(scope, q)
	if err != nil {
		return 0, nil, err
	}
	var total int
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM `+s.items+` WHERE `+countWhere, countArgs.values...).Scan(&total); err != nil {
		return 0, nil, fmt.Errorf("catalog: count: %w", err)
	}

	if len(q.FacetsRequested) == 0 {
		return total, nil, nil
	}
	if total == 0 {
		fc := make(map[string][]catalog.FacetCount, len(q.FacetsRequested))
		for _, k := range q.FacetsRequested {
			fc[k] = []catalog.FacetCount{}
		}
		return 0, fc, nil
	}
	fc, err := s.queryFacetCountsTx(ctx, tx, scope, q)
	if err != nil {
		return 0, nil, err
	}
	return total, fc, nil
}
