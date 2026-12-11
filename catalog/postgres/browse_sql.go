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

const syntheticTotalFacetKey = "__total__"

// baseColumnsForFacets returns the minimal projection needed by the
// materialized base CTE in queryFacetCountsAndTotalTx so unrequested wide
// columns (tags, creators, facets) are never detoasted across the catalog.
func baseColumnsForFacets(facetsRequested []string) string {
	var needKind, needLang, needTags, needCreators, needFacets bool
	for _, k := range facetsRequested {
		switch k {
		case "kind":
			needKind = true
		case "language":
			needLang = true
		case "tags":
			needTags = true
		case "creators":
			needCreators = true
		default:
			needFacets = true
		}
	}
	cols := make([]string, 0, 5)
	if needKind {
		cols = append(cols, "kind")
	}
	if needLang {
		cols = append(cols, "language")
	}
	if needTags {
		cols = append(cols, "tags")
	}
	if needCreators {
		cols = append(cols, "creators")
	}
	if needFacets {
		cols = append(cols, "facets")
	}
	if len(cols) == 0 {
		return "1"
	}
	return strings.Join(cols, ", ")
}

func (s *Store) queryFacetCountsAndTotalTx(ctx context.Context, tx pgx.Tx, scope string, q catalog.BrowseQuery) (int, map[string][]catalog.FacetCount, error) {
	if len(q.FacetsRequested) == 0 {
		return 0, nil, nil
	}
	out := make(map[string][]catalog.FacetCount, len(q.FacetsRequested))
	for _, k := range q.FacetsRequested {
		out[k] = []catalog.FacetCount{}
	}

	where, args, err := buildBrowseWhere(scope, q)
	if err != nil {
		return 0, nil, err
	}

	// Fold exact filtered total into the same materialized base CTE so
	// Browse and CountAndFacets never scan catalog_items twice for count + facets.
	// "__total__" cannot collide with ValidKey (which must start with a-z).
	branches := make([]string, 0, len(q.FacetsRequested)+1)
	branches = append(branches, `SELECT '`+syntheticTotalFacetKey+`'::text AS facet_key, ''::text AS val, COUNT(*)::int AS cnt FROM base`)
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

	baseCols := baseColumnsForFacets(q.FacetsRequested)
	sql := `WITH base AS MATERIALIZED (SELECT ` + baseCols + ` FROM ` + s.items + ` WHERE ` + where + `),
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
		return 0, nil, fmt.Errorf("catalog: facet counts: %w", err)
	}
	defer rows.Close()

	var total int
	for rows.Next() {
		var key, val string
		var cnt int
		if err := rows.Scan(&key, &val, &cnt); err != nil {
			return 0, nil, fmt.Errorf("catalog: scan facet count: %w", err)
		}
		if key == syntheticTotalFacetKey {
			total = cnt
			continue
		}
		out[key] = append(out[key], catalog.FacetCount{Value: val, Count: cnt})
	}
	if err := rows.Err(); err != nil {
		return 0, nil, fmt.Errorf("catalog: iterate facet counts: %w", err)
	}
	return total, out, nil
}

func (s *Store) queryBrowseItemsTx(ctx context.Context, tx pgx.Tx, scope string, q catalog.BrowseQuery, limit int) ([]catalog.Item, error) {
	itemWhere, itemArgs, err := buildBrowseWhere(scope, q)
	if err != nil {
		return nil, err
	}
	orderSQL, err := buildBrowseOrderSQL(q.Sort, q.RandomSeed, itemArgs.add)
	if err != nil {
		return nil, err
	}
	limArg := itemArgs.add(limit)
	offArg := itemArgs.add(q.Offset)
	rows, err := tx.Query(ctx,
		`SELECT `+itemColumns+` FROM `+s.items+` WHERE `+itemWhere+` ORDER BY `+orderSQL+` LIMIT `+limArg+` OFFSET `+offArg,
		itemArgs.values...,
	)
	if err != nil {
		return nil, fmt.Errorf("catalog: browse items: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (catalog.Item, error) {
		return scanItem(row)
	})
	if err != nil {
		return nil, fmt.Errorf("catalog: browse scan: %w", err)
	}
	if items == nil {
		items = []catalog.Item{}
	}
	return items, nil
}

// BrowseItems returns one ordered page of active catalog items without running
// a COUNT(*) or facet aggregation scan. Useful for backfill, candidate
// generation, and empty-query lexical browse paths that do not need totals.
func (s *Store) BrowseItems(ctx context.Context, scope string, q catalog.BrowseQuery) ([]catalog.Item, error) {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	q.FacetsRequested = nil
	q, err = validateBrowseQuery(q, false)
	if err != nil {
		return nil, err
	}
	tx, err := s.beginReadOnlyDiscoveryTx(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	return s.queryBrowseItemsTx(ctx, tx, scope, q, q.Limit)
}

// Browse executes a SQL-backed catalog browse inside a single read-only
// PostgreSQL transaction, returning the requested page, exact filtered Total
// (unless q.NoCount is set without facets), HasMore, and optional single-query
// FacetCounts.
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

	// Fast NoCount path: skip COUNT(*) and probe HasMore via LIMIT+1.
	if q.NoCount && len(q.FacetsRequested) == 0 {
		items, err := s.queryBrowseItemsTx(ctx, tx, scope, q, q.Limit+1)
		if err != nil {
			return res, err
		}
		if len(items) > q.Limit {
			res.HasMore = true
			items = items[:q.Limit]
		}
		res.Items = items
		return res, nil
	}

	var total int
	if len(q.FacetsRequested) > 0 {
		// Single materialized base CTE scan computes both exact total and facets.
		fcTotal, fc, ferr := s.queryFacetCountsAndTotalTx(ctx, tx, scope, q)
		if ferr != nil {
			return res, ferr
		}
		total = fcTotal
		res.FacetCounts = fc
	} else {
		countWhere, countArgs, err := buildBrowseWhere(scope, q)
		if err != nil {
			return res, err
		}
		if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM `+s.items+` WHERE `+countWhere, countArgs.values...).Scan(&total); err != nil {
			return res, fmt.Errorf("catalog: browse count: %w", err)
		}
	}
	res.Total = total

	if total == 0 {
		return res, nil
	}

	if q.Offset < total {
		items, err := s.queryBrowseItemsTx(ctx, tx, scope, q, q.Limit)
		if err != nil {
			return res, err
		}
		res.Items = items
		res.HasMore = q.Offset+len(items) < total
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

	if len(q.FacetsRequested) > 0 {
		return s.queryFacetCountsAndTotalTx(ctx, tx, scope, q)
	}

	countWhere, countArgs, err := buildBrowseWhere(scope, q)
	if err != nil {
		return 0, nil, err
	}
	var total int
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM `+s.items+` WHERE `+countWhere, countArgs.values...).Scan(&total); err != nil {
		return 0, nil, fmt.Errorf("catalog: count: %w", err)
	}
	return total, nil, nil
}
