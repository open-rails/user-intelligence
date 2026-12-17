package postgres

import (
	"context"
	"fmt"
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

	q.ExcludeIDs, err = cleanIDSlice(q.ExcludeIDs, catalog.MaxBrowseExcludeIDs, "exclude_ids")
	if err != nil {
		return catalog.BrowseQuery{}, err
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

func cleanIDSlice(rawIDs []string, maxCount int, field string) ([]string, error) {
	if len(rawIDs) > maxCount {
		return nil, fmt.Errorf("%w: %s exceeds %d entries", catalog.ErrInvalid, field, maxCount)
	}
	if len(rawIDs) == 0 {
		return nil, nil
	}
	clean := make([]string, 0, len(rawIDs))
	seen := make(map[string]struct{}, len(rawIDs))
	for _, raw := range rawIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if len(id) > catalog.MaxIDBytes || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
			return nil, fmt.Errorf("%w: invalid %s entry", catalog.ErrInvalid, field)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		clean = append(clean, id)
	}
	if len(clean) == 0 {
		return nil, nil
	}
	return clean, nil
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

func buildBrowseWhere(scope string, q catalog.BrowseQuery) (string, *sqlArgs, error) {
	return buildCatalogWhere(scope, catalogWhereSpec{
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		ExcludeIDs:         q.ExcludeIDs,
		Filter:             q.Filter,
		ActiveOnly:         true,
	})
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

// discoveryQueryContext caps ctx to the default discovery statement timeout
// without wrapping single read-only SELECTs in 4-RTT BEGIN+SET LOCAL+ROLLBACK
// transactions. When the deadline expires, pgx cancels the query on PostgreSQL.
func discoveryQueryContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	timeoutMS, err := searchStatementTimeoutMS(ctx)
	if err != nil {
		return nil, func() {}, err
	}
	timeout := time.Duration(timeoutMS) * time.Millisecond
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
		return ctx, func() {}, nil
	}
	qctx, cancel := context.WithTimeout(ctx, timeout)
	return qctx, cancel, nil
}

const syntheticTotalFacetKey = "__total__"

// baseColumnsForFacets returns the minimal projection needed by the
// materialized base CTE in buildFacetCountsAndTotalSQL so unrequested wide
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

func (s *Store) buildFacetCountsAndTotalSQL(scope string, q catalog.BrowseQuery) (string, []any, error) {
	where, args, err := buildBrowseWhere(scope, q)
	if err != nil {
		return "", nil, err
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
	return sql, args.values, nil
}

func scanFacetCountsAndTotal(rows pgx.Rows, facetsRequested []string) (int, map[string][]catalog.FacetCount, error) {
	defer rows.Close()
	out := make(map[string][]catalog.FacetCount, len(facetsRequested))
	for _, k := range facetsRequested {
		out[k] = []catalog.FacetCount{}
	}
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

func (s *Store) buildBrowseItemsSQL(scope string, q catalog.BrowseQuery, limit int) (string, []any, error) {
	itemWhere, itemArgs, err := buildBrowseWhere(scope, q)
	if err != nil {
		return "", nil, err
	}
	orderSQL, err := buildBrowseOrderSQL(q.Sort, q.RandomSeed, itemArgs.add)
	if err != nil {
		return "", nil, err
	}
	limArg := itemArgs.add(limit)
	offArg := itemArgs.add(q.Offset)
	sql := `SELECT ` + itemColumns + ` FROM ` + s.items + ` WHERE ` + itemWhere + ` ORDER BY ` + orderSQL + ` LIMIT ` + limArg + ` OFFSET ` + offArg
	return sql, itemArgs.values, nil
}

func collectBrowseItems(rows pgx.Rows) ([]catalog.Item, error) {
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

// BrowseItems returns one ordered page of active catalog items in a single
// round-trip without running a COUNT(*) or facet aggregation scan.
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
	qctx, cancel, err := discoveryQueryContext(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	sql, args, err := s.buildBrowseItemsSQL(scope, q, q.Limit)
	if err != nil {
		return nil, err
	}
	rows, err := s.readPool.Query(qctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("catalog: browse items: %w", err)
	}
	return collectBrowseItems(rows)
}

// Browse executes a SQL-backed catalog browse in a single PostgreSQL wire
// round-trip (direct SELECT for NoCount, or pipelined pgx.Batch for count/facets
// + page items), returning the requested page, exact filtered Total (unless
// q.NoCount is set without facets), HasMore, and optional FacetCounts.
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
	qctx, cancel, err := discoveryQueryContext(ctx)
	if err != nil {
		return res, err
	}
	defer cancel()

	// Fast NoCount path: single SELECT with LIMIT+1 (1 wire RTT).
	if q.NoCount && len(q.FacetsRequested) == 0 {
		sql, args, err := s.buildBrowseItemsSQL(scope, q, q.Limit+1)
		if err != nil {
			return res, err
		}
		rows, err := s.readPool.Query(qctx, sql, args...)
		if err != nil {
			return res, fmt.Errorf("catalog: browse items: %w", err)
		}
		items, err := collectBrowseItems(rows)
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

	// Pipeline count/facets + page SELECT in a single pgx.Batch (1 wire RTT).
	batch := &pgx.Batch{}
	hasFacets := len(q.FacetsRequested) > 0
	if hasFacets {
		fSQL, fArgs, ferr := s.buildFacetCountsAndTotalSQL(scope, q)
		if ferr != nil {
			return res, ferr
		}
		batch.Queue(fSQL, fArgs...)
	} else {
		countWhere, countArgs, cerr := buildBrowseWhere(scope, q)
		if cerr != nil {
			return res, cerr
		}
		batch.Queue(`SELECT COUNT(*) FROM `+s.items+` WHERE `+countWhere, countArgs.values...)
	}

	itemSQL, itemArgs, err := s.buildBrowseItemsSQL(scope, q, q.Limit)
	if err != nil {
		return res, err
	}
	batch.Queue(itemSQL, itemArgs...)

	br := s.readPool.SendBatch(qctx, batch)
	defer br.Close()

	var total int
	if hasFacets {
		rows, ferr := br.Query()
		if ferr != nil {
			return res, fmt.Errorf("catalog: facet counts: %w", ferr)
		}
		fcTotal, fc, serr := scanFacetCountsAndTotal(rows, q.FacetsRequested)
		if serr != nil {
			return res, serr
		}
		total = fcTotal
		res.FacetCounts = fc
	} else {
		if err := br.QueryRow().Scan(&total); err != nil {
			return res, fmt.Errorf("catalog: browse count: %w", err)
		}
	}
	res.Total = total

	itemRows, ierr := br.Query()
	if ierr != nil {
		return res, fmt.Errorf("catalog: browse items: %w", ierr)
	}
	items, serr := collectBrowseItems(itemRows)
	if serr != nil {
		return res, serr
	}
	if err := br.Close(); err != nil {
		return res, fmt.Errorf("catalog: browse batch close: %w", err)
	}

	if total == 0 || q.Offset >= total {
		res.Items = []catalog.Item{}
		res.HasMore = false
		return res, nil
	}
	res.Items = items
	res.HasMore = q.Offset+len(items) < total
	return res, nil
}

// CountAndFacets computes exact filtered Total and optional single-query
// FacetCounts in a single PostgreSQL wire round-trip without scanning catalog
// items into Go RAM.
func (s *Store) CountAndFacets(ctx context.Context, scope string, q catalog.BrowseQuery) (int, map[string][]catalog.FacetCount, error) {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return 0, nil, err
	}
	q, err = validateBrowseQuery(q, true)
	if err != nil {
		return 0, nil, err
	}
	qctx, cancel, err := discoveryQueryContext(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer cancel()

	if len(q.FacetsRequested) > 0 {
		fSQL, fArgs, ferr := s.buildFacetCountsAndTotalSQL(scope, q)
		if ferr != nil {
			return 0, nil, ferr
		}
		rows, err := s.readPool.Query(qctx, fSQL, fArgs...)
		if err != nil {
			return 0, nil, fmt.Errorf("catalog: facet counts: %w", err)
		}
		return scanFacetCountsAndTotal(rows, q.FacetsRequested)
	}

	countWhere, countArgs, err := buildBrowseWhere(scope, q)
	if err != nil {
		return 0, nil, err
	}
	var total int
	if err := s.readPool.QueryRow(qctx, `SELECT COUNT(*) FROM `+s.items+` WHERE `+countWhere, countArgs.values...).Scan(&total); err != nil {
		return 0, nil, fmt.Errorf("catalog: count: %w", err)
	}
	return total, nil, nil
}

// GatherCandidates executes multiple bounded candidate branches (IDs, creators,
// tags, facets, newest) in a single SQL UNION ALL round-trip on readPool,
// deduplicating candidate keys in PostgreSQL before hydrating item columns.
func (s *Store) GatherCandidates(ctx context.Context, scope string, q catalog.CandidateQuery) ([]catalog.Item, error) {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	if len(q.Branches) == 0 {
		return []catalog.Item{}, nil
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
		ActiveOnly:         true,
		Limit:              catalog.DefaultListLimit,
	})
	if err != nil {
		return nil, err
	}
	baseExcl, err := cleanIDSlice(q.ExcludeIDs, catalog.MaxBrowseExcludeIDs, "exclude_ids")
	if err != nil {
		return nil, err
	}

	baseWhere, args, err := buildCatalogWhere(scope, catalogWhereSpec{
		System:             lf.System,
		Type:               lf.Type,
		Tags:               lf.Tags,
		Creators:           lf.Creators,
		Language:           lf.Language,
		AllowedAccessTiers: lf.AllowedAccessTiers,
		Country:            lf.Country,
		ExcludeIDs:         baseExcl,
		Filter:             lf.Filter,
		ActiveOnly:         true,
	})
	if err != nil {
		return nil, err
	}

	branchSQLs := make([]string, 0, len(q.Branches))
	for _, br := range q.Branches {
		w := baseWhere
		if len(br.IDs) > 0 {
			ids, err := cleanIDSlice(br.IDs, catalog.MaxListByIDs, "ids")
			if err != nil {
				return nil, err
			}
			if len(ids) == 0 {
				continue
			}
			w += ` AND id = ANY(` + args.add(ids) + `::text[])`
		}
		if len(br.Creators) > 0 {
			blf, err := catalog.ValidateListFilter(catalog.ListFilter{Creators: br.Creators, Limit: catalog.DefaultListLimit})
			if err != nil {
				return nil, err
			}
			if len(blf.Creators) > 0 {
				w += ` AND creators && ` + args.add(blf.Creators) + `::text[]`
			}
		}
		if len(br.ExcludeIDs) > 0 {
			excl, err := cleanIDSlice(br.ExcludeIDs, catalog.MaxBrowseExcludeIDs, "branch.exclude_ids")
			if err != nil {
				return nil, err
			}
			if len(excl) > 0 {
				w += ` AND NOT (id = ANY(` + args.add(excl) + `::text[]))`
			}
		}
		if br.ExtraFilter != nil {
			normExtra, err := br.ExtraFilter.Normalize()
			if err != nil {
				return nil, err
			}
			extraSQL, err := compileFilterSQL(normExtra, args.add)
			if err != nil {
				return nil, err
			}
			w += ` AND ` + extraSQL
		}

		sub := `SELECT system, kind, id FROM ` + s.items + ` WHERE ` + w
		if br.Limit > 0 {
			lim := br.Limit
			if lim > catalog.MaxListLimit {
				lim = catalog.MaxListLimit
			}
			sub += ` ORDER BY published_at DESC NULLS LAST, updated_at DESC, system ASC, kind ASC, id ASC LIMIT ` + args.add(lim)
		}
		branchSQLs = append(branchSQLs, `(`+sub+`)`)
	}
	if len(branchSQLs) == 0 {
		return []catalog.Item{}, nil
	}

	qctx, cancel, err := discoveryQueryContext(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	fullSQL := `WITH gathered AS (` + strings.Join(branchSQLs, ` UNION ALL `) + `),
dedup AS (SELECT DISTINCT system, kind, id FROM gathered)
SELECT ` + prefixedItemColumns("c") + `
FROM dedup d
JOIN ` + s.items + ` c
  ON c.scope = $1 AND c.system = d.system AND c.kind = d.kind AND c.id = d.id`

	rows, err := s.readPool.Query(qctx, fullSQL, args.values...)
	if err != nil {
		return nil, fmt.Errorf("catalog: gather candidates: %w", err)
	}
	return collectBrowseItems(rows)
}
