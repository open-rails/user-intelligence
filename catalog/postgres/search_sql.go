package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/catalog"
	"golang.org/x/text/unicode/norm"
)

const (
	defaultSearchStatementTimeoutMS = 2000
	trgmStrictWordSimThreshold      = "0.35"
	maxPerRouteCandidates           = 400
	minPerRouteCandidates           = 100
)

func perRouteCandidateLimit(limit int) int {
	perRoute := limit * 2
	if perRoute < minPerRouteCandidates {
		return minPerRouteCandidates
	}
	if perRoute > maxPerRouteCandidates {
		return maxPerRouteCandidates
	}
	return perRoute
}

type searchCapabilities struct {
	pgroongaSchema         string // sanitized SQL identifier when pgroonga is installed
	pgroongaSearchTermsIdx bool   // true when catalog_items_search_terms_pgroonga_idx exists (gates Route 4 &@~)
	pgroongaBodyIdx        bool   // true when catalog_items_body_pgroonga_idx exists (gates Route 3 PGroonga body path)
	pgroongaUseCondition   bool   // true when pgroonga_condition() and search_terms PGroonga index both exist
	pgroongaUsePrimary     bool   // true when readPool cannot serve PGroonga index lookups and SearchLexical must route to primary
	pgtrgmSchema           string // sanitized SQL identifier when pg_trgm is installed
	pgtrgmBodyIdx          bool   // true when catalog_items_body_trgm_idx exists (gates Route 6 <<%)
}

func pgroongaReplicaNeedsPrimaryFromWAL(inRecovery bool, walRM, enableWAL string) bool {
	if !inRecovery {
		return false
	}
	return !strings.EqualFold(strings.TrimSpace(walRM), "on") &&
		!strings.EqualFold(strings.TrimSpace(enableWAL), "on")
}

func isPGroongaError(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if containsPGroongaMarker(pgErr.Message) ||
			containsPGroongaMarker(pgErr.Detail) ||
			containsPGroongaMarker(pgErr.Hint) ||
			containsPGroongaMarker(pgErr.Where) {
			return true
		}
	}
	return containsPGroongaMarker(err.Error())
}

func containsPGroongaMarker(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(lower, "pgroonga") || strings.Contains(lower, "pgrn")
}

func searchStatementTimeoutMS(ctx context.Context) (int, error) {
	timeoutMS := defaultSearchStatementTimeoutMS
	if deadline, ok := ctx.Deadline(); ok {
		rem := int(time.Until(deadline).Milliseconds())
		if rem <= 0 {
			return 0, context.DeadlineExceeded
		}
		if rem < timeoutMS {
			timeoutMS = rem
		}
	}
	return timeoutMS, nil
}

func (s *Store) probePGroongaReplica(ctx context.Context, caps searchCapabilities) (bool, error) {
	if s.readPool == nil || s.readPool == s.pool {
		return false, nil
	}
	if !caps.pgroongaSearchTermsIdx && !caps.pgroongaBodyIdx {
		return false, nil
	}

	var inRecovery bool
	var walRM, enableWAL string
	if err := s.readPool.QueryRow(ctx, `
		SELECT
			pg_is_in_recovery(),
			COALESCE(current_setting('pgroonga.enable_wal_resource_manager', true), ''),
			COALESCE(current_setting('pgroonga.enable_wal', true), '')
	`).Scan(&inRecovery, &walRM, &enableWAL); err != nil {
		if isPGroongaError(err) {
			return true, nil
		}
		return false, fmt.Errorf("catalog: probe pgroonga replica wal settings: %w", err)
	}
	if pgroongaReplicaNeedsPrimaryFromWAL(inRecovery, walRM, enableWAL) {
		return true, nil
	}

	// Even when WAL settings report enabled, indexes created before WAL
	// replication was turned on can still be missing Groonga object files on
	// the replica. Run a bounded read-only smoke probe on s.readPool.
	tx, err := s.readPool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return false, fmt.Errorf("catalog: begin pgroonga replica probe tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	timeoutMS, err := searchStatementTimeoutMS(ctx)
	if err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = "+strconv.Itoa(timeoutMS)); err != nil {
		return false, fmt.Errorf("catalog: set pgroonga replica probe timeout: %w", err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL enable_seqscan = off"); err != nil {
		return false, fmt.Errorf("catalog: set pgroonga replica probe plan: %w", err)
	}

	var probeSQL string
	var probeArgs []any
	if caps.pgroongaSearchTermsIdx {
		if caps.pgroongaUseCondition {
			probeSQL = `SELECT 1 FROM ` + s.items + ` WHERE search_terms OPERATOR(` + caps.pgroongaSchema + `.&@~) ` +
				caps.pgroongaSchema + `.pgroonga_condition(query => $1, index_name => $2) LIMIT 1`
			probeArgs = []any{"a", s.schema + `.catalog_items_search_terms_pgroonga_idx`}
		} else {
			probeSQL = `SELECT 1 FROM ` + s.items + ` WHERE search_terms OPERATOR(` + caps.pgroongaSchema + `.&@~) 'a' LIMIT 1`
		}
	} else {
		probeSQL = `SELECT 1 FROM ` + s.items + ` WHERE body_text LIKE 'a' LIMIT 1`
	}

	var dummy int
	err = tx.QueryRow(ctx, probeSQL, probeArgs...).Scan(&dummy)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		if isPGroongaError(err) {
			return true, nil
		}
		return false, fmt.Errorf("catalog: probe pgroonga replica index: %w", err)
	}
	return false, nil
}

func (s *Store) loadSearchCapabilities(ctx context.Context) (searchCapabilities, error) {
	s.capsMu.RLock()
	if s.capsChecked {
		caps := s.caps
		s.capsMu.RUnlock()
		return caps, nil
	}
	s.capsMu.RUnlock()

	type extProbe struct {
		caps              searchCapabilities
		pgroongaRawSchema string
	}
	probed, err := withReadFallback(ctx, s, func(pool *pgxpool.Pool) (extProbe, error) {
		rows, qerr := pool.Query(ctx, `
			SELECT e.extname, n.nspname
			FROM pg_extension e
			JOIN pg_namespace n ON n.oid = e.extnamespace
			WHERE e.extname IN ('pgroonga', 'pg_trgm')
		`)
		if qerr != nil {
			// Never cache transient errors.
			return extProbe{}, fmt.Errorf("catalog: probe search extensions: %w", qerr)
		}
		defer rows.Close()

		var out extProbe
		for rows.Next() {
			var ext, nsp string
			if serr := rows.Scan(&ext, &nsp); serr != nil {
				return extProbe{}, fmt.Errorf("catalog: scan search extensions: %w", serr)
			}
			quoted := pgx.Identifier{nsp}.Sanitize()
			switch ext {
			case "pgroonga":
				out.caps.pgroongaSchema = quoted
				out.pgroongaRawSchema = nsp
			case "pg_trgm":
				out.caps.pgtrgmSchema = quoted
			}
		}
		if rerr := rows.Err(); rerr != nil {
			return extProbe{}, fmt.Errorf("catalog: read search extensions: %w", rerr)
		}
		return out, nil
	})
	if err != nil {
		return searchCapabilities{}, err
	}
	caps := probed.caps
	pgroongaRawSchema := probed.pgroongaRawSchema

	if pgroongaRawSchema != "" || caps.pgtrgmSchema != "" {
		type idxProbe struct {
			hasCond            bool
			hasSearchTermsIdx  bool
			hasBodyPGroongaIdx bool
			hasBodyTrgmIdx     bool
		}
		idx, ierr := withReadFallback(ctx, s, func(pool *pgxpool.Pool) (idxProbe, error) {
			var out idxProbe
			qerr := pool.QueryRow(ctx, `
				SELECT
					CASE WHEN $1 <> '' THEN EXISTS (
						SELECT 1 FROM pg_proc p
						JOIN pg_namespace n ON n.oid = p.pronamespace
						WHERE n.nspname = $1 AND p.proname = 'pgroonga_condition'
					) ELSE false END,
					EXISTS (
						SELECT 1 FROM pg_indexes
						WHERE schemaname = $2 AND tablename = 'catalog_items' AND indexname = 'catalog_items_search_terms_pgroonga_idx'
					),
					EXISTS (
						SELECT 1 FROM pg_indexes
						WHERE schemaname = $2 AND tablename = 'catalog_items' AND indexname = 'catalog_items_body_pgroonga_idx'
					),
					EXISTS (
						SELECT 1 FROM pg_indexes
						WHERE schemaname = $2 AND tablename = 'catalog_items' AND indexname = 'catalog_items_body_trgm_idx'
					)
			`, pgroongaRawSchema, s.rawSchema).Scan(&out.hasCond, &out.hasSearchTermsIdx, &out.hasBodyPGroongaIdx, &out.hasBodyTrgmIdx)
			if qerr != nil {
				return idxProbe{}, fmt.Errorf("catalog: probe search indexes: %w", qerr)
			}
			return out, nil
		})
		if ierr != nil {
			return searchCapabilities{}, ierr
		}
		if pgroongaRawSchema != "" {
			caps.pgroongaSearchTermsIdx = idx.hasSearchTermsIdx
			caps.pgroongaBodyIdx = idx.hasBodyPGroongaIdx
			caps.pgroongaUseCondition = idx.hasCond && idx.hasSearchTermsIdx
		}
		if caps.pgtrgmSchema != "" {
			caps.pgtrgmBodyIdx = idx.hasBodyTrgmIdx
		}
	}

	if s.hasDistinctReadPool() && (caps.pgroongaSearchTermsIdx || caps.pgroongaBodyIdx) {
		if s.replicaInCooldown() {
			// Replica is currently in transient cooldown; route this call to
			// primary without permanently caching pgroongaUsePrimary.
			caps.pgroongaUsePrimary = true
			return caps, nil
		}
		usePrimary, perr := s.probePGroongaReplica(ctx, caps)
		if perr != nil {
			if shouldFallbackToPrimary(ctx, perr) {
				s.tripReplicaCooldown()
				caps.pgroongaUsePrimary = true
				return caps, nil
			}
			// Never cache transient errors.
			return searchCapabilities{}, perr
		}
		caps.pgroongaUsePrimary = usePrimary
	}

	s.capsMu.Lock()
	s.caps = caps
	s.capsChecked = true
	s.capsMu.Unlock()
	return caps, nil
}

func validateLexicalSearchQuery(q catalog.LexicalSearchQuery) (catalog.LexicalSearchQuery, error) {
	q.Query = strings.TrimSpace(q.Query)
	if len(q.Query) > catalog.MaxSearchQueryBytes || !utf8.ValidString(q.Query) || strings.ContainsRune(q.Query, 0) {
		return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: query must be <= %d valid UTF-8 bytes without NUL", catalog.ErrInvalid, catalog.MaxSearchQueryBytes)
	}
	if q.Query != "" {
		if utf8.RuneCountInString(q.Query) > catalog.MaxSearchQueryRunes {
			return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: query exceeds %d runes", catalog.ErrInvalid, catalog.MaxSearchQueryRunes)
		}
		rawTokens := strings.Fields(q.Query)
		if len(rawTokens) > catalog.MaxSearchTokens {
			return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: query exceeds %d tokens", catalog.ErrInvalid, catalog.MaxSearchTokens)
		}
		for _, tok := range rawTokens {
			if utf8.RuneCountInString(tok) > catalog.MaxSearchTokenRunes {
				return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: query token exceeds %d runes", catalog.ErrInvalid, catalog.MaxSearchTokenRunes)
			}
		}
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
		Limit:              q.Limit,
	})
	if err != nil {
		return catalog.LexicalSearchQuery{}, err
	}
	q.System = lf.System
	q.Type = lf.Type
	q.Tags = lf.Tags
	q.Creators = lf.Creators
	q.Language = lf.Language
	q.AllowedAccessTiers = lf.AllowedAccessTiers
	q.Country = lf.Country
	q.Filter = lf.Filter
	q.Limit = lf.Limit

	prefLang := strings.ToLower(strings.TrimSpace(q.PreferredLanguage))
	if len(prefLang) > catalog.MaxLanguageBytes || !utf8.ValidString(prefLang) || strings.ContainsRune(prefLang, 0) {
		return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: invalid preferred_language", catalog.ErrInvalid)
	}
	q.PreferredLanguage = prefLang

	q.Sort = strings.TrimSpace(q.Sort)
	if q.Sort != "" && q.Sort != "relevance" {
		if _, _, err := parseBrowseSort(q.Sort); err != nil {
			return catalog.LexicalSearchQuery{}, err
		}
	}

	q.RandomSeed = strings.TrimSpace(q.RandomSeed)
	if len(q.RandomSeed) > maxBrowseRandomSeedBytes || !utf8.ValidString(q.RandomSeed) || strings.ContainsRune(q.RandomSeed, 0) {
		return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: random_seed must be <= %d valid UTF-8 bytes without NUL", catalog.ErrInvalid, maxBrowseRandomSeedBytes)
	}

	if q.Offset < 0 || q.Offset > catalog.MaxOffset {
		return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: offset must be 0-%d", catalog.ErrInvalid, catalog.MaxOffset)
	}

	facets, err := catalog.ValidateFacetsRequested(q.FacetsRequested)
	if err != nil {
		return catalog.LexicalSearchQuery{}, err
	}
	q.FacetsRequested = facets

	q.ExcludeIDs, err = cleanIDSlice(q.ExcludeIDs, catalog.MaxBrowseExcludeIDs, "exclude_ids")
	if err != nil {
		return catalog.LexicalSearchQuery{}, err
	}
	return q, nil
}

func isSQLSortableLexicalSort(sortMode string) bool {
	return sortMode != "" && sortMode != "relevance"
}

func (s *Store) selectLexicalPool(caps searchCapabilities) *pgxpool.Pool {
	usesPGroonga := (caps.pgroongaSchema != "" && caps.pgroongaSearchTermsIdx) || caps.pgroongaBodyIdx
	if s.pgroongaForcePrimary.Load() || (usesPGroonga && caps.pgroongaUsePrimary) {
		return s.pool
	}
	return s.preferredReadPool()
}

func runLexicalWithFallback[T any](ctx context.Context, s *Store, caps searchCapabilities, fn func(pool *pgxpool.Pool) (T, error)) (T, error) {
	targetPool := s.selectLexicalPool(caps)
	val, err := fn(targetPool)
	if err == nil || targetPool == s.pool {
		return val, err
	}
	if isPGroongaError(err) {
		s.pgroongaForcePrimary.Store(true)
		return fn(s.pool)
	}
	if shouldFallbackToPrimary(ctx, err) {
		s.tripReplicaCooldown()
		return fn(s.pool)
	}
	return val, err
}

func emptyLexicalFacetCounts(requested []string) map[string][]catalog.FacetCount {
	if len(requested) == 0 {
		return nil
	}
	out := make(map[string][]catalog.FacetCount, len(requested))
	for _, k := range requested {
		out[k] = []catalog.FacetCount{}
	}
	return out
}

// normalizeSearchQuery mirrors the PostgreSQL ui_search_normalize(text) SQL
// function in Go to eliminate a dedicated normalization round trip per search:
// strips zero-width characters (U+200B/200C/200D/FEFF), NFKD decomposes,
// strips Latin combining diacritics U+0300..U+036F (preserving Japanese
// dakuten U+3099 and handakuten U+309A), NFC recomposes, lowercases, and
// collapses whitespace runs to single spaces.
func normalizeSearchQuery(raw string) string {
	if raw == "" {
		return ""
	}
	var stripped strings.Builder
	stripped.Grow(len(raw))
	for _, r := range raw {
		switch r {
		case '\u200B', '\u200C', '\u200D', '\uFEFF':
			continue
		}
		stripped.WriteRune(r)
	}
	nfkd := norm.NFKD.String(stripped.String())
	var noDiacritics strings.Builder
	noDiacritics.Grow(len(nfkd))
	for _, r := range nfkd {
		if r >= 0x0300 && r <= 0x036F {
			continue
		}
		noDiacritics.WriteRune(r)
	}
	nfc := norm.NFC.String(noDiacritics.String())
	return strings.Join(strings.Fields(strings.ToLower(nfc)), " ")
}

type lexicalItemKey struct {
	system string
	kind   string
	id     string
}

type lexicalCandidate struct {
	item      catalog.Item
	normTitle string
	namesText string
	sig       lexicalSignals
	scored    bool
	score     float64
	reason    string
}

// SearchLexical executes a bounded, read-only, multi-route indexed lexical and
// fuzzy search over active catalog items in scope, returning candidates with
// deterministic non-overlapping tier scores.
func (s *Store) SearchLexical(ctx context.Context, scope string, q catalog.LexicalSearchQuery) ([]catalog.LexicalSearchHit, error) {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	q, err = validateLexicalSearchQuery(q)
	if err != nil {
		return nil, err
	}
	if q.Query == "" {
		items, berr := s.BrowseItems(ctx, scope, catalog.BrowseQuery{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         q.ExcludeIDs,
			Filter:             q.Filter,
			Sort:               "newest",
			Limit:              q.Limit,
		})
		if berr != nil {
			return nil, berr
		}
		hits := make([]catalog.LexicalSearchHit, len(items))
		for i, it := range items {
			hits[i] = catalog.LexicalSearchHit{
				Item:   it,
				Score:  1.0,
				Reason: "newest",
			}
		}
		return hits, nil
	}

	normQ := normalizeSearchQuery(q.Query)
	if normQ == "" {
		return []catalog.LexicalSearchHit{}, nil
	}

	caps, err := s.loadSearchCapabilities(ctx)
	if err != nil {
		return nil, err
	}

	execSearch := s.searchLexicalOnPool
	if s.searchLexicalOnPoolFn != nil {
		execSearch = s.searchLexicalOnPoolFn
	}

	return runLexicalWithFallback(ctx, s, caps, func(pool *pgxpool.Pool) ([]catalog.LexicalSearchHit, error) {
		return execSearch(ctx, pool, scope, q, normQ, caps)
	})
}

// SearchLexicalPage executes a paginated multi-route lexical search with exact
// total match counts, optional SQL facet aggregation, and SQL-pushed sorting
// and offset pagination (past MaxListLimit up to catalog.MaxOffset) for
// SQL-sortable modes ("newest", "oldest", "title", "random", "numeric:*").
func (s *Store) SearchLexicalPage(ctx context.Context, scope string, q catalog.LexicalSearchQuery) (catalog.LexicalSearchResult, error) {
	empty := catalog.LexicalSearchResult{Hits: []catalog.LexicalSearchHit{}}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return empty, err
	}
	q, err = validateLexicalSearchQuery(q)
	if err != nil {
		return empty, err
	}
	if q.Query == "" {
		browseSort := q.Sort
		if browseSort == "" || browseSort == "relevance" {
			browseSort = "newest"
		}
		br, berr := s.Browse(ctx, scope, catalog.BrowseQuery{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         q.ExcludeIDs,
			Filter:             q.Filter,
			Sort:               browseSort,
			RandomSeed:         q.RandomSeed,
			Limit:              q.Limit,
			Offset:             q.Offset,
			FacetsRequested:    q.FacetsRequested,
			NoCount:            q.NoCount,
		})
		if berr != nil {
			return empty, berr
		}
		hits := make([]catalog.LexicalSearchHit, len(br.Items))
		for i, it := range br.Items {
			hits[i] = catalog.LexicalSearchHit{
				Item:   it,
				Score:  1.0,
				Reason: browseSort,
			}
		}
		return catalog.LexicalSearchResult{
			Hits:        hits,
			Total:       br.Total,
			HasMore:     br.HasMore,
			FacetCounts: br.FacetCounts,
		}, nil
	}

	normQ := normalizeSearchQuery(q.Query)
	if normQ == "" {
		return catalog.LexicalSearchResult{
			Hits:        []catalog.LexicalSearchHit{},
			Total:       0,
			HasMore:     false,
			FacetCounts: emptyLexicalFacetCounts(q.FacetsRequested),
		}, nil
	}

	caps, err := s.loadSearchCapabilities(ctx)
	if err != nil {
		return empty, err
	}

	execPage := s.searchLexicalPageOnPool
	if s.searchLexicalPageOnPoolFn != nil {
		execPage = s.searchLexicalPageOnPoolFn
	}

	return runLexicalWithFallback(ctx, s, caps, func(pool *pgxpool.Pool) (catalog.LexicalSearchResult, error) {
		return execPage(ctx, pool, scope, q, normQ, caps)
	})
}

func (s *Store) buildLexicalRoutesSQL(routes []string) string {
	return `WITH matched AS (` + strings.Join(routes, ` UNION ALL `) + `),
agg AS (
	SELECT
		system,
		kind,
		id,
		bool_or(route = 1) AS hit_exact,
		bool_or(route = 2) AS hit_prefix,
		bool_or(route = 3) AS hit_sub,
		bool_or(route = 4) AS hit_pgroonga,
		MAX(CASE WHEN route = 4 THEN raw_score ELSE 0.0::double precision END) AS pgroonga_raw,
		bool_or(route = 5) AS hit_fts,
		MAX(CASE WHEN route = 5 THEN raw_score ELSE 0.0::double precision END) AS fts_raw,
		bool_or(route = 6) AS hit_trgm,
		MAX(CASE WHEN route = 6 THEN raw_score ELSE 0.0::double precision END) AS trgm_raw
	FROM matched
	GROUP BY system, kind, id
)
SELECT ` + prefixedItemColumns("c") + `, c.norm_title, c.names_text,
	a.hit_exact, a.hit_prefix, a.hit_sub, a.hit_pgroonga, a.pgroonga_raw, a.hit_fts, a.fts_raw, a.hit_trgm, a.trgm_raw
FROM agg a
JOIN ` + s.items + ` c
  ON c.scope = $1 AND c.system = a.system AND c.kind = a.kind AND c.id = a.id`
}

func scanLexicalRows(rows pgx.Rows, candidates map[lexicalItemKey]*lexicalCandidate) error {
	defer rows.Close()
	for rows.Next() {
		var (
			normTitle   string
			namesText   string
			hitExact    bool
			hitPrefix   bool
			hitSub      bool
			hitPGroonga bool
			pgroongaRaw float64
			hitFTS      bool
			ftsRaw      float64
			hitTrgm     bool
			trgmRaw     float64
		)
		it, err := scanItemWithExtra(rows,
			&normTitle,
			&namesText,
			&hitExact,
			&hitPrefix,
			&hitSub,
			&hitPGroonga,
			&pgroongaRaw,
			&hitFTS,
			&ftsRaw,
			&hitTrgm,
			&trgmRaw,
		)
		if err != nil {
			return fmt.Errorf("catalog: scan search hit: %w", err)
		}
		k := lexicalItemKey{system: it.System, kind: it.Type, id: it.ID}
		if existing, ok := candidates[k]; ok {
			existing.sig.hitExact = existing.sig.hitExact || hitExact
			existing.sig.hitPrefix = existing.sig.hitPrefix || hitPrefix
			existing.sig.hitSub = existing.sig.hitSub || hitSub
			existing.sig.hitPGroonga = existing.sig.hitPGroonga || hitPGroonga
			if pgroongaRaw > existing.sig.pgroongaRaw {
				existing.sig.pgroongaRaw = pgroongaRaw
			}
			existing.sig.hitFTS = existing.sig.hitFTS || hitFTS
			if ftsRaw > existing.sig.ftsRaw {
				existing.sig.ftsRaw = ftsRaw
			}
			existing.sig.hitTrgm = existing.sig.hitTrgm || hitTrgm
			if trgmRaw > existing.sig.trgmRaw {
				existing.sig.trgmRaw = trgmRaw
			}
			existing.scored = false
			continue
		}
		candidates[k] = &lexicalCandidate{
			item:      it,
			normTitle: normTitle,
			namesText: namesText,
			sig: lexicalSignals{
				hitExact:    hitExact,
				hitPrefix:   hitPrefix,
				hitSub:      hitSub,
				hitPGroonga: hitPGroonga,
				pgroongaRaw: pgroongaRaw,
				hitFTS:      hitFTS,
				ftsRaw:      ftsRaw,
				hitTrgm:     hitTrgm,
				trgmRaw:     trgmRaw,
			},
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("catalog: iterate search hits: %w", err)
	}
	return nil
}

func (s *Store) buildPhase1Routes(baseWhere, perRouteArg, normQ string, tokens []string, caps searchCapabilities, baseArgs []any) ([]string, []any) {
	p1Args := append([]any(nil), baseArgs...)
	p1Arg := func(v any) string {
		p1Args = append(p1Args, v)
		return "$" + strconv.Itoa(len(p1Args))
	}
	normQArg := p1Arg(normQ)
	prefixArg := p1Arg(escapeLikePattern(normQ) + "%")

	routes := make([]string, 0, 4)

	// Route 1: Exact normalized term match (GIN on search_terms).
	routes = append(routes, `(SELECT system, kind, id, 1::int AS route, 1.0::double precision AS raw_score FROM `+s.items+
		` WHERE `+baseWhere+` AND search_terms @> ARRAY[`+normQArg+`::text]`+
		` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)

	// Route 2: Normalized title prefix match (B-tree text_pattern_ops on norm_title).
	routes = append(routes, `(SELECT system, kind, id, 2::int AS route, 1.0::double precision AS raw_score FROM `+s.items+
		` WHERE `+baseWhere+` AND norm_title LIKE `+prefixArg+` ESCAPE E'\\'`+
		` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)

	// Route 4 (optional): PGroonga prefix/term search on search_terms.
	if caps.pgroongaSchema != "" && caps.pgroongaSearchTermsIdx {
		if pgQ := buildPGroongaPrefixQuery(tokens); pgQ != "" {
			pgQArg := p1Arg(pgQ)
			pgExpr := pgQArg
			if caps.pgroongaUseCondition {
				pgExpr = caps.pgroongaSchema + `.pgroonga_condition(query => ` + pgQArg + `, index_name => ` + p1Arg(s.schema+`.catalog_items_search_terms_pgroonga_idx`) + `)`
			}
			routes = append(routes, `(SELECT system, kind, id, 4::int AS route, GREATEST(0.0::double precision, `+caps.pgroongaSchema+`.pgroonga_score(tableoid, ctid)::double precision) AS raw_score FROM `+s.items+
				` WHERE `+baseWhere+` AND search_terms OPERATOR(`+caps.pgroongaSchema+`.&@~) `+pgExpr+
				` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
		}
	}

	// Route 5: Weighted FTS (GIN on search_weighted_tsv).
	if prefixTSQ := buildASCIIPrefixTSQuery(tokens); prefixTSQ != "" {
		tsqArg := p1Arg(prefixTSQ)
		routes = append(routes, `(SELECT system, kind, id, 5::int AS route, ts_rank_cd(search_weighted_tsv, to_tsquery('simple', `+tsqArg+`))::double precision AS raw_score FROM `+s.items+
			` WHERE `+baseWhere+` AND search_weighted_tsv @@ to_tsquery('simple', `+tsqArg+`)`+
			` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
	} else {
		routes = append(routes, `(SELECT system, kind, id, 5::int AS route, ts_rank_cd(search_weighted_tsv, websearch_to_tsquery('simple', `+normQArg+`))::double precision AS raw_score FROM `+s.items+
			` WHERE `+baseWhere+` AND search_weighted_tsv @@ websearch_to_tsquery('simple', `+normQArg+`)`+
			` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
	}
	return routes, p1Args
}

func (s *Store) runTrgmPhase(ctx context.Context, pool *pgxpool.Pool, baseWhere, perRouteArg, normQ string, caps searchCapabilities, baseArgs []any, candidates map[lexicalItemKey]*lexicalCandidate) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return fmt.Errorf("catalog: begin trgm search tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	trgmArgs := append([]any(nil), baseArgs...)
	trgmNormArg := "$" + strconv.Itoa(len(trgmArgs)+1)
	trgmArgs = append(trgmArgs, normQ)
	trgmRoute := `(SELECT system, kind, id, 6::int AS route, ` + caps.pgtrgmSchema + `.strict_word_similarity(` + trgmNormArg + `, body_text)::double precision AS raw_score FROM ` + s.items +
		` WHERE ` + baseWhere + ` AND ` + trgmNormArg + ` OPERATOR(` + caps.pgtrgmSchema + `.<<%) body_text` +
		` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT ` + perRouteArg + `)`

	batch := &pgx.Batch{}
	batch.Queue("SET LOCAL pg_trgm.strict_word_similarity_threshold = " + trgmStrictWordSimThreshold)
	batch.Queue(s.buildLexicalRoutesSQL([]string{trgmRoute}), trgmArgs...)

	br := tx.SendBatch(ctx, batch)
	defer br.Close()
	if _, err := br.Exec(); err != nil {
		return fmt.Errorf("catalog: set pg_trgm threshold: %w", err)
	}
	rows, err := br.Query()
	if err != nil {
		return fmt.Errorf("catalog: lexical search: %w", err)
	}
	if err := scanLexicalRows(rows, candidates); err != nil {
		return err
	}
	return br.Close()
}

func (s *Store) lexicalSubColumn(normQ string, caps searchCapabilities) string {
	if caps.pgroongaBodyIdx || hasCJK(normQ) || utf8.RuneCountInString(normQ) >= 3 {
		return "body_text"
	}
	return "names_text"
}

// buildLexicalMatchCTE builds the deduplicated unified match CTE (without
// per-route LIMIT truncation) used for exact COUNT(*), SQL facet aggregation,
// and SQL-pushed ORDER BY / LIMIT / OFFSET pagination.
func (s *Store) buildLexicalMatchCTE(
	baseWhere, normQ string,
	tokens []string,
	caps searchCapabilities,
	includeSub bool,
	baseArgs []any,
) (string, []any) {
	a := &sqlArgs{values: append([]any(nil), baseArgs...)}
	normQArg := a.add(normQ)
	prefixArg := a.add(escapeLikePattern(normQ) + "%")

	branches := make([]string, 0, 5)
	// Route 1: Exact normalized term match (GIN on search_terms).
	branches = append(branches, `(SELECT system, kind, id FROM `+s.items+
		` WHERE `+baseWhere+` AND search_terms @> ARRAY[`+normQArg+`::text])`)
	// Route 2: Normalized title prefix match (B-tree text_pattern_ops on norm_title).
	branches = append(branches, `(SELECT system, kind, id FROM `+s.items+
		` WHERE `+baseWhere+` AND norm_title LIKE `+prefixArg+` ESCAPE E'\\')`)
	// Route 4 (optional): PGroonga prefix/term search on search_terms.
	if caps.pgroongaSchema != "" && caps.pgroongaSearchTermsIdx {
		if pgQ := buildPGroongaPrefixQuery(tokens); pgQ != "" {
			pgQArg := a.add(pgQ)
			pgExpr := pgQArg
			if caps.pgroongaUseCondition {
				pgExpr = caps.pgroongaSchema + `.pgroonga_condition(query => ` + pgQArg + `, index_name => ` + a.add(s.schema+`.catalog_items_search_terms_pgroonga_idx`) + `)`
			}
			branches = append(branches, `(SELECT system, kind, id FROM `+s.items+
				` WHERE `+baseWhere+` AND search_terms OPERATOR(`+caps.pgroongaSchema+`.&@~) `+pgExpr+`)`)
		}
	}
	// Route 5: Weighted FTS (GIN on search_weighted_tsv).
	if prefixTSQ := buildASCIIPrefixTSQuery(tokens); prefixTSQ != "" {
		tsqArg := a.add(prefixTSQ)
		branches = append(branches, `(SELECT system, kind, id FROM `+s.items+
			` WHERE `+baseWhere+` AND search_weighted_tsv @@ to_tsquery('simple', `+tsqArg+`))`)
	} else {
		branches = append(branches, `(SELECT system, kind, id FROM `+s.items+
			` WHERE `+baseWhere+` AND search_weighted_tsv @@ websearch_to_tsquery('simple', `+normQArg+`))`)
	}
	// Route 3 (optional): Substring LIKE match (included when indexed by PGroonga or required for non-PGroonga CJK).
	if includeSub {
		containsArg := a.add("%" + escapeLikePattern(normQ) + "%")
		subCol := s.lexicalSubColumn(normQ, caps)
		branches = append(branches, `(SELECT system, kind, id FROM `+s.items+
			` WHERE `+baseWhere+` AND `+subCol+` LIKE `+containsArg+` ESCAPE E'\\')`)
	}

	return `matched_keys AS (` + strings.Join(branches, ` UNION `) + `)`, a.values
}

func (s *Store) buildLexicalSubMatchCTE(baseWhere, normQ string, caps searchCapabilities, baseArgs []any) (string, []any) {
	a := &sqlArgs{values: append([]any(nil), baseArgs...)}
	containsArg := a.add("%" + escapeLikePattern(normQ) + "%")
	subCol := s.lexicalSubColumn(normQ, caps)
	cte := `matched_keys AS (SELECT system, kind, id FROM ` + s.items +
		` WHERE ` + baseWhere + ` AND ` + subCol + ` LIKE ` + containsArg + ` ESCAPE E'\\')`
	return cte, a.values
}

func (s *Store) buildLexicalTrgmMatchCTE(baseWhere, normQ string, caps searchCapabilities, baseArgs []any) (string, []any) {
	a := &sqlArgs{values: append([]any(nil), baseArgs...)}
	normArg := a.add(normQ)
	cte := `matched_keys AS (SELECT system, kind, id FROM ` + s.items +
		` WHERE ` + baseWhere + ` AND ` + normArg + ` OPERATOR(` + caps.pgtrgmSchema + `.<<%) body_text)`
	return cte, a.values
}

func (s *Store) buildLexicalCountSQL(matchCTE string, matchArgs []any) (string, []any) {
	sql := `WITH ` + matchCTE + ` SELECT COUNT(*)::int FROM matched_keys`
	return sql, append([]any(nil), matchArgs...)
}

func (s *Store) buildLexicalFacetCountsAndTotalSQL(matchCTE string, matchArgs []any, facetsRequested []string) (string, []any) {
	a := &sqlArgs{values: append([]any(nil), matchArgs...)}
	baseCols := baseColumnsForFacetsWithAlias("c", facetsRequested)
	tail := buildFacetCountTailSQL(facetsRequested, a.add)
	sql := `WITH ` + matchCTE + `,
base AS MATERIALIZED (
	SELECT ` + baseCols + `
	FROM matched_keys m
	JOIN ` + s.items + ` c
	  ON c.scope = $1 AND c.system = m.system AND c.kind = m.kind AND c.id = m.id
),
` + tail
	return sql, a.values
}

func (s *Store) buildLexicalSortedPageSQL(matchCTE string, matchArgs []any, sortMode, randomSeed string, limit, offset int) (string, []any, error) {
	a := &sqlArgs{values: append([]any(nil), matchArgs...)}
	orderSQL, err := buildBrowseOrderSQLWithAlias("c", sortMode, randomSeed, a.add)
	if err != nil {
		return "", nil, err
	}
	limArg := a.add(limit)
	offArg := a.add(offset)
	sql := `WITH ` + matchCTE + `
SELECT ` + prefixedItemColumns("c") + `
FROM matched_keys m
JOIN ` + s.items + ` c
  ON c.scope = $1 AND c.system = m.system AND c.kind = m.kind AND c.id = m.id
ORDER BY ` + orderSQL + `
LIMIT ` + limArg + ` OFFSET ` + offArg
	return sql, a.values, nil
}

func (s *Store) searchLexicalPageOnPool(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope string,
	q catalog.LexicalSearchQuery,
	normQ string,
	caps searchCapabilities,
) (catalog.LexicalSearchResult, error) {
	if isSQLSortableLexicalSort(q.Sort) {
		return s.searchLexicalSortedOnPool(ctx, pool, scope, q, normQ, caps)
	}
	return s.searchLexicalRelevancePageOnPool(ctx, pool, scope, q, normQ, caps)
}

func (s *Store) runSortedMatchBatch(
	ctx context.Context,
	pool *pgxpool.Pool,
	matchCTE string,
	matchArgs []any,
	q catalog.LexicalSearchQuery,
) ([]catalog.Item, int, map[string][]catalog.FacetCount, bool, error) {
	if q.NoCount && len(q.FacetsRequested) == 0 {
		pageSQL, pageArgs, err := s.buildLexicalSortedPageSQL(matchCTE, matchArgs, q.Sort, q.RandomSeed, q.Limit+1, q.Offset)
		if err != nil {
			return nil, 0, nil, false, err
		}
		rows, err := pool.Query(ctx, pageSQL, pageArgs...)
		if err != nil {
			return nil, 0, nil, false, fmt.Errorf("catalog: lexical sorted search: %w", err)
		}
		items, err := collectBrowseItems(rows)
		if err != nil {
			return nil, 0, nil, false, err
		}
		hasMore := false
		if len(items) > q.Limit {
			hasMore = true
			items = items[:q.Limit]
		}
		return items, 0, nil, hasMore, nil
	}

	batch := &pgx.Batch{}
	hasFacets := len(q.FacetsRequested) > 0
	if hasFacets {
		fSQL, fArgs := s.buildLexicalFacetCountsAndTotalSQL(matchCTE, matchArgs, q.FacetsRequested)
		batch.Queue(fSQL, fArgs...)
	} else {
		cSQL, cArgs := s.buildLexicalCountSQL(matchCTE, matchArgs)
		batch.Queue(cSQL, cArgs...)
	}
	pageSQL, pageArgs, err := s.buildLexicalSortedPageSQL(matchCTE, matchArgs, q.Sort, q.RandomSeed, q.Limit, q.Offset)
	if err != nil {
		return nil, 0, nil, false, err
	}
	batch.Queue(pageSQL, pageArgs...)

	br := pool.SendBatch(ctx, batch)
	defer br.Close()

	var (
		total  int
		facets map[string][]catalog.FacetCount
	)
	if hasFacets {
		rows, ferr := br.Query()
		if ferr != nil {
			return nil, 0, nil, false, fmt.Errorf("catalog: lexical facet counts: %w", ferr)
		}
		tot, fc, serr := scanFacetCountsAndTotal(rows, q.FacetsRequested)
		if serr != nil {
			return nil, 0, nil, false, serr
		}
		total = tot
		facets = fc
	} else {
		if err := br.QueryRow().Scan(&total); err != nil {
			return nil, 0, nil, false, fmt.Errorf("catalog: lexical count: %w", err)
		}
	}

	itemRows, ierr := br.Query()
	if ierr != nil {
		return nil, 0, nil, false, fmt.Errorf("catalog: lexical sorted items: %w", ierr)
	}
	items, serr := collectBrowseItems(itemRows)
	if serr != nil {
		return nil, 0, nil, false, serr
	}
	if err := br.Close(); err != nil {
		return nil, 0, nil, false, fmt.Errorf("catalog: lexical sorted batch close: %w", err)
	}
	if total == 0 || q.Offset >= total {
		return []catalog.Item{}, total, facets, false, nil
	}
	return items, total, facets, q.Offset+len(items) < total, nil
}

func (s *Store) runSortedTrgmBatch(
	ctx context.Context,
	pool *pgxpool.Pool,
	baseWhere, normQ string,
	caps searchCapabilities,
	baseArgs []any,
	q catalog.LexicalSearchQuery,
) ([]catalog.Item, int, map[string][]catalog.FacetCount, bool, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, 0, nil, false, fmt.Errorf("catalog: begin trgm sorted search tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	matchCTE, matchArgs := s.buildLexicalTrgmMatchCTE(baseWhere, normQ, caps, baseArgs)
	batch := &pgx.Batch{}
	batch.Queue("SET LOCAL pg_trgm.strict_word_similarity_threshold = " + trgmStrictWordSimThreshold)

	noCountOnly := q.NoCount && len(q.FacetsRequested) == 0
	hasFacets := len(q.FacetsRequested) > 0
	if !noCountOnly {
		if hasFacets {
			fSQL, fArgs := s.buildLexicalFacetCountsAndTotalSQL(matchCTE, matchArgs, q.FacetsRequested)
			batch.Queue(fSQL, fArgs...)
		} else {
			cSQL, cArgs := s.buildLexicalCountSQL(matchCTE, matchArgs)
			batch.Queue(cSQL, cArgs...)
		}
	}
	pageLimit := q.Limit
	if noCountOnly {
		pageLimit = q.Limit + 1
	}
	pageSQL, pageArgs, err := s.buildLexicalSortedPageSQL(matchCTE, matchArgs, q.Sort, q.RandomSeed, pageLimit, q.Offset)
	if err != nil {
		return nil, 0, nil, false, err
	}
	batch.Queue(pageSQL, pageArgs...)

	br := tx.SendBatch(ctx, batch)
	defer br.Close()

	if _, err := br.Exec(); err != nil {
		return nil, 0, nil, false, fmt.Errorf("catalog: set pg_trgm threshold: %w", err)
	}

	var (
		total  int
		facets map[string][]catalog.FacetCount
	)
	if !noCountOnly {
		if hasFacets {
			rows, ferr := br.Query()
			if ferr != nil {
				return nil, 0, nil, false, fmt.Errorf("catalog: trgm lexical facet counts: %w", ferr)
			}
			tot, fc, serr := scanFacetCountsAndTotal(rows, q.FacetsRequested)
			if serr != nil {
				return nil, 0, nil, false, serr
			}
			total = tot
			facets = fc
		} else {
			if err := br.QueryRow().Scan(&total); err != nil {
				return nil, 0, nil, false, fmt.Errorf("catalog: trgm lexical count: %w", err)
			}
		}
	}

	itemRows, ierr := br.Query()
	if ierr != nil {
		return nil, 0, nil, false, fmt.Errorf("catalog: trgm lexical sorted items: %w", ierr)
	}
	items, serr := collectBrowseItems(itemRows)
	if serr != nil {
		return nil, 0, nil, false, serr
	}
	if err := br.Close(); err != nil {
		return nil, 0, nil, false, fmt.Errorf("catalog: trgm lexical sorted batch close: %w", err)
	}

	if noCountOnly {
		hasMore := false
		if len(items) > q.Limit {
			hasMore = true
			items = items[:q.Limit]
		}
		return items, 0, nil, hasMore, nil
	}
	if total == 0 || q.Offset >= total {
		return []catalog.Item{}, total, facets, false, nil
	}
	return items, total, facets, q.Offset+len(items) < total, nil
}

func (s *Store) searchLexicalSortedOnPool(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope string,
	q catalog.LexicalSearchQuery,
	normQ string,
	caps searchCapabilities,
) (catalog.LexicalSearchResult, error) {
	empty := catalog.LexicalSearchResult{Hits: []catalog.LexicalSearchHit{}}
	qctx, cancel, err := discoveryQueryContext(ctx)
	if err != nil {
		return empty, err
	}
	defer cancel()

	tokens := strings.Fields(normQ)
	if len(tokens) > catalog.MaxSearchTokens {
		tokens = tokens[:catalog.MaxSearchTokens]
	}
	useTrgm := caps.pgtrgmSchema != "" && caps.pgtrgmBodyIdx && hasTrgmEligibleToken(tokens)

	baseWhere, baseArgs, err := buildCatalogWhere(scope, catalogWhereSpec{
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
	if err != nil {
		return empty, err
	}

	includeSub := caps.pgroongaBodyIdx || (hasCJK(normQ) && !caps.pgroongaSearchTermsIdx)
	matchCTE, matchArgs := s.buildLexicalMatchCTE(baseWhere, normQ, tokens, caps, includeSub, baseArgs.values)
	items, total, facets, hasMore, err := s.runSortedMatchBatch(qctx, pool, matchCTE, matchArgs, q)
	if err != nil {
		return empty, err
	}

	reason := "lexical_match"
	noMatches := (!q.NoCount && total == 0) || (q.NoCount && q.Offset == 0 && len(items) == 0)
	if noMatches && !includeSub {
		subCTE, subArgs := s.buildLexicalSubMatchCTE(baseWhere, normQ, caps, baseArgs.values)
		items, total, facets, hasMore, err = s.runSortedMatchBatch(qctx, pool, subCTE, subArgs, q)
		if err != nil {
			return empty, err
		}
		noMatches = (!q.NoCount && total == 0) || (q.NoCount && q.Offset == 0 && len(items) == 0)
	}
	if noMatches && useTrgm {
		items, total, facets, hasMore, err = s.runSortedTrgmBatch(qctx, pool, baseWhere, normQ, caps, baseArgs.values, q)
		if err != nil {
			return empty, err
		}
		reason = "fuzzy_match"
	}

	hits := make([]catalog.LexicalSearchHit, len(items))
	for i, it := range items {
		hits[i] = catalog.LexicalSearchHit{
			Item:   it,
			Score:  1.0,
			Reason: reason,
		}
	}
	return catalog.LexicalSearchResult{
		Hits:        hits,
		Total:       total,
		HasMore:     hasMore,
		FacetCounts: facets,
	}, nil
}

type lexicalCandidateResult struct {
	hits      []catalog.LexicalSearchHit
	truncated bool
	ranSub    bool
	ranTrgm   bool
	baseWhere string
	baseArgs  []any
	tokens    []string
}

func (s *Store) searchLexicalCandidatesOnPool(
	qctx context.Context,
	pool *pgxpool.Pool,
	scope string,
	q catalog.LexicalSearchQuery,
	normQ string,
	caps searchCapabilities,
) (lexicalCandidateResult, error) {
	tokens := strings.Fields(normQ)
	if len(tokens) > catalog.MaxSearchTokens {
		tokens = tokens[:catalog.MaxSearchTokens]
	}
	useTrgm := caps.pgtrgmSchema != "" && caps.pgtrgmBodyIdx && hasTrgmEligibleToken(tokens)

	baseWhere, baseArgs, err := buildCatalogWhere(scope, catalogWhereSpec{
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
	if err != nil {
		return lexicalCandidateResult{}, err
	}
	// Preserve clean baseArgs before adding perRouteArg so count CTEs can reuse them.
	cleanBaseArgs := append([]any(nil), baseArgs.values...)
	perRoute := perRouteCandidateLimit(q.Limit)
	perRouteArg := baseArgs.add(perRoute)

	candidates := make(map[lexicalItemKey]*lexicalCandidate)
	runRoutes := func(routes []string, args []any) error {
		if len(routes) == 0 {
			return nil
		}
		rows, qerr := pool.Query(qctx, s.buildLexicalRoutesSQL(routes), args...)
		if qerr != nil {
			return fmt.Errorf("catalog: lexical search: %w", qerr)
		}
		return scanLexicalRows(rows, candidates)
	}

	// Phase 1: Fast indexed routes only (1 wire RTT directly on pool).
	p1Routes, p1Args := s.buildPhase1Routes(baseWhere, perRouteArg, normQ, tokens, caps, baseArgs.values)
	if err := runRoutes(p1Routes, p1Args); err != nil {
		return lexicalCandidateResult{}, err
	}

	preferredLang := q.PreferredLanguage
	if preferredLang == "" {
		preferredLang = q.Language
	}

	// Score Phase 1 candidates once and cache the result so Phase 1 hits are
	// never re-scored unless Phase 2 merges additional route signals into them.
	topTierCount := 0
	for _, cand := range candidates {
		cand.score, cand.reason = scoreLexicalCandidate(normQ, tokens, cand.normTitle, cand.namesText, cand.sig, preferredLang, cand.item.Language)
		cand.scored = true
		if cand.score >= 0.84 {
			topTierCount++
		}
	}

	// Short-circuit expensive substring (LIKE '%...%') and fuzzy (pg_trgm <<%)
	// fallbacks when Phase 1 already satisfied Limit with higher-tier hits.
	needSub := topTierCount < q.Limit && (!caps.pgroongaSearchTermsIdx || len(candidates) < q.Limit)
	ranSub := false
	if needSub {
		ranSub = true
		p2Args := append([]any(nil), baseArgs.values...)
		containsArg := "$" + strconv.Itoa(len(p2Args)+1)
		p2Args = append(p2Args, "%"+escapeLikePattern(normQ)+"%")
		subCol := s.lexicalSubColumn(normQ, caps)
		subRoute := `(SELECT system, kind, id, 3::int AS route, 1.0::double precision AS raw_score FROM ` + s.items +
			` WHERE ` + baseWhere + ` AND ` + subCol + ` LIKE ` + containsArg + ` ESCAPE E'\\'` +
			` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT ` + perRouteArg + `)`
		if err := runRoutes([]string{subRoute}, p2Args); err != nil {
			return lexicalCandidateResult{}, err
		}
	}

	// Phase 2b: Typo-safe fuzzy match via pg_trgm strict_word_similarity.
	ranTrgm := false
	if useTrgm && len(candidates) < q.Limit {
		ranTrgm = true
		if err := s.runTrgmPhase(qctx, pool, baseWhere, perRouteArg, normQ, caps, baseArgs.values, candidates); err != nil {
			return lexicalCandidateResult{}, err
		}
	}

	hits := make([]catalog.LexicalSearchHit, 0, len(candidates))
	for _, cand := range candidates {
		if !cand.scored {
			cand.score, cand.reason = scoreLexicalCandidate(normQ, tokens, cand.normTitle, cand.namesText, cand.sig, preferredLang, cand.item.Language)
			cand.scored = true
		}
		if cand.score <= 0 {
			continue
		}
		hits = append(hits, catalog.LexicalSearchHit{
			Item:   cand.item,
			Score:  roundLexicalScore(cand.score),
			Reason: cand.reason,
		})
	}

	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Score != hits[j].Score {
			return hits[i].Score > hits[j].Score
		}
		var pi, pj time.Time
		if hits[i].Item.PublishedAt != nil {
			pi = *hits[i].Item.PublishedAt
		}
		if hits[j].Item.PublishedAt != nil {
			pj = *hits[j].Item.PublishedAt
		}
		if !pi.Equal(pj) {
			return pi.After(pj)
		}
		if !hits[i].Item.UpdatedAt.Equal(hits[j].Item.UpdatedAt) {
			return hits[i].Item.UpdatedAt.After(hits[j].Item.UpdatedAt)
		}
		if hits[i].Item.System != hits[j].Item.System {
			return hits[i].Item.System < hits[j].Item.System
		}
		if hits[i].Item.Type != hits[j].Item.Type {
			return hits[i].Item.Type < hits[j].Item.Type
		}
		return hits[i].Item.ID < hits[j].Item.ID
	})

	truncated := len(candidates) >= perRoute || (!ranSub && !caps.pgroongaSearchTermsIdx) || (useTrgm && !ranTrgm)
	return lexicalCandidateResult{
		hits:      hits,
		truncated: truncated,
		ranSub:    ranSub,
		ranTrgm:   ranTrgm,
		baseWhere: baseWhere,
		baseArgs:  cleanBaseArgs,
		tokens:    tokens,
	}, nil
}

func (s *Store) searchLexicalOnPool(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope string,
	q catalog.LexicalSearchQuery,
	normQ string,
	caps searchCapabilities,
) ([]catalog.LexicalSearchHit, error) {
	qctx, cancel, err := discoveryQueryContext(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()

	candRes, err := s.searchLexicalCandidatesOnPool(qctx, pool, scope, q, normQ, caps)
	if err != nil {
		return nil, err
	}
	hits := candRes.hits
	if len(hits) > q.Limit {
		hits = hits[:q.Limit]
	}
	if hits == nil {
		hits = []catalog.LexicalSearchHit{}
	}
	return hits, nil
}

func (s *Store) runLexicalCountAndFacets(
	ctx context.Context,
	pool *pgxpool.Pool,
	matchCTE string,
	matchArgs []any,
	facetsRequested []string,
) (int, map[string][]catalog.FacetCount, error) {
	if len(facetsRequested) > 0 {
		fSQL, fArgs := s.buildLexicalFacetCountsAndTotalSQL(matchCTE, matchArgs, facetsRequested)
		rows, err := pool.Query(ctx, fSQL, fArgs...)
		if err != nil {
			return 0, nil, fmt.Errorf("catalog: lexical facet counts: %w", err)
		}
		return scanFacetCountsAndTotal(rows, facetsRequested)
	}
	cSQL, cArgs := s.buildLexicalCountSQL(matchCTE, matchArgs)
	var total int
	if err := pool.QueryRow(ctx, cSQL, cArgs...).Scan(&total); err != nil {
		return 0, nil, fmt.Errorf("catalog: lexical count: %w", err)
	}
	return total, nil, nil
}

func (s *Store) runTrgmCountAndFacets(
	ctx context.Context,
	pool *pgxpool.Pool,
	baseWhere, normQ string,
	caps searchCapabilities,
	baseArgs []any,
	facetsRequested []string,
) (int, map[string][]catalog.FacetCount, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return 0, nil, fmt.Errorf("catalog: begin trgm count tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	matchCTE, matchArgs := s.buildLexicalTrgmMatchCTE(baseWhere, normQ, caps, baseArgs)
	batch := &pgx.Batch{}
	batch.Queue("SET LOCAL pg_trgm.strict_word_similarity_threshold = " + trgmStrictWordSimThreshold)
	hasFacets := len(facetsRequested) > 0
	if hasFacets {
		fSQL, fArgs := s.buildLexicalFacetCountsAndTotalSQL(matchCTE, matchArgs, facetsRequested)
		batch.Queue(fSQL, fArgs...)
	} else {
		cSQL, cArgs := s.buildLexicalCountSQL(matchCTE, matchArgs)
		batch.Queue(cSQL, cArgs...)
	}

	br := tx.SendBatch(ctx, batch)
	defer br.Close()
	if _, err := br.Exec(); err != nil {
		return 0, nil, fmt.Errorf("catalog: set pg_trgm threshold: %w", err)
	}
	if hasFacets {
		rows, ferr := br.Query()
		if ferr != nil {
			return 0, nil, fmt.Errorf("catalog: trgm lexical facet counts: %w", ferr)
		}
		tot, fc, serr := scanFacetCountsAndTotal(rows, facetsRequested)
		if serr != nil {
			return 0, nil, serr
		}
		if err := br.Close(); err != nil {
			return 0, nil, fmt.Errorf("catalog: trgm count batch close: %w", err)
		}
		return tot, fc, nil
	}
	var total int
	if err := br.QueryRow().Scan(&total); err != nil {
		return 0, nil, fmt.Errorf("catalog: trgm lexical count: %w", err)
	}
	if err := br.Close(); err != nil {
		return 0, nil, fmt.Errorf("catalog: trgm count batch close: %w", err)
	}
	return total, nil, nil
}

func (s *Store) searchLexicalRelevancePageOnPool(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope string,
	q catalog.LexicalSearchQuery,
	normQ string,
	caps searchCapabilities,
) (catalog.LexicalSearchResult, error) {
	empty := catalog.LexicalSearchResult{Hits: []catalog.LexicalSearchHit{}}
	qctx, cancel, err := discoveryQueryContext(ctx)
	if err != nil {
		return empty, err
	}
	defer cancel()

	candRes, err := s.searchLexicalCandidatesOnPool(qctx, pool, scope, q, normQ, caps)
	if err != nil {
		return empty, err
	}
	allHits := candRes.hits
	if len(allHits) == 0 {
		return catalog.LexicalSearchResult{
			Hits:        []catalog.LexicalSearchHit{},
			Total:       0,
			HasMore:     false,
			FacetCounts: emptyLexicalFacetCounts(q.FacetsRequested),
		}, nil
	}

	var (
		total  int
		facets map[string][]catalog.FacetCount
	)
	if !q.NoCount || len(q.FacetsRequested) > 0 {
		if !candRes.truncated {
			total = len(allHits)
			if len(q.FacetsRequested) > 0 {
				items := make([]catalog.Item, len(allHits))
				for i, h := range allHits {
					items[i] = h.Item
				}
				facets = catalog.ComputeFacetCounts(items, q.FacetsRequested)
			}
		} else {
			includeSub := caps.pgroongaBodyIdx || (hasCJK(normQ) && !caps.pgroongaSearchTermsIdx)
			matchCTE, matchArgs := s.buildLexicalMatchCTE(candRes.baseWhere, normQ, candRes.tokens, caps, includeSub, candRes.baseArgs)
			total, facets, err = s.runLexicalCountAndFacets(qctx, pool, matchCTE, matchArgs, q.FacetsRequested)
			if err != nil {
				return empty, err
			}
			if total == 0 && !includeSub && candRes.ranSub {
				subCTE, subArgs := s.buildLexicalSubMatchCTE(candRes.baseWhere, normQ, caps, candRes.baseArgs)
				total, facets, err = s.runLexicalCountAndFacets(qctx, pool, subCTE, subArgs, q.FacetsRequested)
				if err != nil {
					return empty, err
				}
			}
			if total == 0 && candRes.ranTrgm {
				total, facets, err = s.runTrgmCountAndFacets(qctx, pool, candRes.baseWhere, normQ, caps, candRes.baseArgs, q.FacetsRequested)
				if err != nil {
					return empty, err
				}
			}
			if total < len(allHits) {
				total = len(allHits)
			}
		}
	}

	var (
		pageHits    []catalog.LexicalSearchHit
		tailHasMore bool
	)
	if q.Offset < len(allHits) {
		end := min(q.Offset+q.Limit, len(allHits))
		pageHits = append(pageHits, allHits[q.Offset:end]...)
	}
	if len(pageHits) < q.Limit && q.Offset > 0 && (q.NoCount || q.Offset+len(pageHits) < total) {
		need := q.Limit - len(pageHits)
		bfOffset := max(q.Offset-len(allHits), 0)
		bfExcl := mergeClampedExcludeIDs(q.ExcludeIDs, allHits)
		tailQ := q
		tailQ.Sort = "newest"
		tailQ.ExcludeIDs = bfExcl
		tailQ.Limit = need
		tailQ.Offset = bfOffset
		tailQ.FacetsRequested = nil
		tailQ.NoCount = true
		tailRes, terr := s.searchLexicalSortedOnPool(ctx, pool, scope, tailQ, normQ, caps)
		if terr != nil {
			return empty, terr
		}
		pageHits = append(pageHits, tailRes.Hits...)
		tailHasMore = tailRes.HasMore
	}
	if pageHits == nil {
		pageHits = []catalog.LexicalSearchHit{}
	}

	hasMore := false
	if q.NoCount && len(q.FacetsRequested) == 0 {
		hasMore = q.Offset+len(pageHits) < len(allHits) || tailHasMore
	} else {
		hasMore = q.Offset+len(pageHits) < total
	}
	return catalog.LexicalSearchResult{
		Hits:        pageHits,
		Total:       total,
		HasMore:     hasMore,
		FacetCounts: facets,
	}, nil
}

func mergeClampedExcludeIDs(base []string, hits []catalog.LexicalSearchHit) []string {
	capHint := min(len(base)+len(hits), catalog.MaxBrowseExcludeIDs)
	seen := make(map[string]struct{}, capHint)
	out := make([]string, 0, capHint)
	for _, id := range base {
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
		if len(out) >= catalog.MaxBrowseExcludeIDs {
			return out
		}
	}
	for _, h := range hits {
		id := h.Item.ID
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
		if len(out) >= catalog.MaxBrowseExcludeIDs {
			return out
		}
	}
	return out
}

type lexicalSignals struct {
	hitExact    bool
	hitPrefix   bool
	hitSub      bool
	hitPGroonga bool
	pgroongaRaw float64
	hitFTS      bool
	ftsRaw      float64
	hitTrgm     bool
	trgmRaw     float64
}

// scoreLexicalCandidate computes deterministic, strictly non-overlapping tier
// scores:
//   - Exact title:                  1.00
//   - Exact alias:                  0.92
//   - Title/alias prefix:           0.84 .. 0.89
//   - Title/alias substring:        0.76 .. 0.81
//   - All-token / PGroonga / FTS:   0.55 .. 0.74
//   - pg_trgm fuzzy/typo match:     0.20 .. 0.49
//
// An optional small language tie-break (+0.005) prefers requested-language
// matches within the same tier without ever crossing tier boundaries.
func scoreLexicalCandidate(
	normQ string,
	tokens []string,
	normTitle string,
	namesText string,
	sig lexicalSignals,
	preferredLang string,
	itemLang string,
) (float64, string) {
	var aliases []string
	if namesText != "" {
		parts := strings.Split(namesText, "\n")
		if normTitle != "" && len(parts) > 0 && parts[0] == normTitle {
			aliases = parts[1:]
		} else {
			aliases = parts
		}
	}

	var score float64
	var reason string

	switch {
	case normTitle != "" && normTitle == normQ:
		score = 1.00
		reason = "exact_title"

	case hasExactName(aliases, normQ):
		score = 0.92
		reason = "exact_alias"

	default:
		if ratio, ok := bestPrefixRatio(normTitle, aliases, normQ); ok {
			score = 0.84 + 0.05*clamp01(ratio)
			reason = "prefix_match"
		} else if ratio, ok := bestSubstringRatio(normTitle, aliases, normQ); ok {
			score = 0.76 + 0.05*clamp01(ratio)
			reason = "substring_match"
		} else if sig.hitPGroonga || sig.hitFTS || sig.hitExact || sig.hitSub {
			raw := math.Max(sig.pgroongaRaw, sig.ftsRaw)
			if raw <= 0 {
				if sig.hitExact {
					raw = 2.0
				} else if sig.hitPGroonga {
					raw = 1.0
				} else {
					raw = 0.5
				}
			}
			score = 0.55 + 0.17*(raw/(raw+1.0))
			if len(tokens) > 0 && allTokensIn(normTitle, tokens) {
				score += 0.02
			}
			if score > 0.74 {
				score = 0.74
			}
			reason = "lexical_match"
		} else if sig.hitTrgm {
			sim := clamp01(sig.trgmRaw)
			score = 0.20 + 0.29*sim
			reason = "fuzzy_match"
		}
	}

	if score > 0 && preferredLang != "" && strings.EqualFold(itemLang, preferredLang) {
		// Small deterministic preference within a tier (minimum tier gap is 0.02).
		score += 0.005
	}
	return score, reason
}

func hasExactName(names []string, normQ string) bool {
	for _, n := range names {
		if n != "" && n == normQ {
			return true
		}
	}
	return false
}

func bestPrefixRatio(normTitle string, aliases []string, normQ string) (float64, bool) {
	best := 0.0
	found := false
	qLen := float64(utf8.RuneCountInString(normQ))
	if normTitle != "" && strings.HasPrefix(normTitle, normQ) {
		best = qLen / float64(utf8.RuneCountInString(normTitle))
		found = true
	}
	for _, a := range aliases {
		if a != "" && strings.HasPrefix(a, normQ) {
			r := (qLen / float64(utf8.RuneCountInString(a))) * 0.95
			if !found || r > best {
				best = r
				found = true
			}
		}
	}
	return best, found
}

func bestSubstringRatio(normTitle string, aliases []string, normQ string) (float64, bool) {
	best := 0.0
	found := false
	qLen := float64(utf8.RuneCountInString(normQ))
	if normTitle != "" && strings.Contains(normTitle, normQ) {
		best = qLen / float64(utf8.RuneCountInString(normTitle))
		found = true
	}
	for _, a := range aliases {
		if a != "" && strings.Contains(a, normQ) {
			r := (qLen / float64(utf8.RuneCountInString(a))) * 0.95
			if !found || r > best {
				best = r
				found = true
			}
		}
	}
	return best, found
}

func allTokensIn(s string, tokens []string) bool {
	if s == "" || len(tokens) == 0 {
		return false
	}
	for _, tok := range tokens {
		if !strings.Contains(s, tok) {
			return false
		}
	}
	return true
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) || v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func roundLexicalScore(s float64) float64 {
	return math.Round(s*1e6) / 1e6
}

func escapeLikePattern(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch r {
		case '\\', '%', '_':
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// buildPGroongaPrefixQuery builds a safe PGroonga &@~ query expression:
//   - Pure ASCII alphanumeric tokens use Groonga prefix syntax ("star*") because
//     TokenBigram indexes contiguous ASCII runs as single lexicon terms.
//   - CJK and punctuated tokens use quoted phrase syntax ("なると", "(foo)") with
//     \ and " escaped so TokenBigram matches 3+ char CJK sequences (including
//     unify_kana) and Groonga operators (OR, -, +, (, ), ", *, :, ~) never cause
//     syntax errors or operator injection.
func buildPGroongaPrefixQuery(tokens []string) string {
	if len(tokens) == 0 {
		return ""
	}
	parts := make([]string, 0, len(tokens))
	for _, tok := range tokens {
		if tok == "" {
			continue
		}
		if isASCIIAlphaNum(tok) {
			parts = append(parts, tok+"*")
		} else {
			parts = append(parts, `"`+escapePGroongaQuoted(tok)+`"`)
		}
	}
	return strings.Join(parts, " ")
}

func isASCIIAlphaNum(tok string) bool {
	if tok == "" {
		return false
	}
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return false
		}
	}
	return true
}

func escapePGroongaQuoted(tok string) string {
	var b strings.Builder
	b.Grow(len(tok))
	for _, r := range tok {
		if r == '\\' || r == '"' {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// buildASCIIPrefixTSQuery builds a safe PostgreSQL to_tsquery('simple', ...)
// expression (e.g. "star & voyag:*") when every token is purely ASCII letters
// or digits; returns "" otherwise so callers fall back to websearch_to_tsquery.
func buildASCIIPrefixTSQuery(tokens []string) string {
	if len(tokens) == 0 {
		return ""
	}
	for _, tok := range tokens {
		if tok == "" {
			return ""
		}
		for i := 0; i < len(tok); i++ {
			c := tok[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
				return ""
			}
		}
	}
	parts := make([]string, len(tokens))
	for i, tok := range tokens {
		parts[i] = tok + ":*"
	}
	return strings.Join(parts, " & ")
}

func hasCJK(s string) bool {
	for _, r := range s {
		if isCJKRune(r) {
			return true
		}
	}
	return false
}

func isCJKRune(r rune) bool {
	return unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul)
}

func hasTrgmEligibleToken(tokens []string) bool {
	for _, tok := range tokens {
		if utf8.RuneCountInString(tok) < 3 {
			continue
		}
		if hasCJK(tok) {
			continue
		}
		hasLetter := false
		for _, r := range tok {
			if unicode.IsLetter(r) {
				hasLetter = true
				break
			}
		}
		if hasLetter {
			return true
		}
	}
	return false
}
