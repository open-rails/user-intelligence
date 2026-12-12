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
	maxLexicalExcludeIDs            = 500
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

	rows, err := s.readPool.Query(ctx, `
		SELECT e.extname, n.nspname
		FROM pg_extension e
		JOIN pg_namespace n ON n.oid = e.extnamespace
		WHERE e.extname IN ('pgroonga', 'pg_trgm')
	`)
	if err != nil {
		// Never cache transient errors.
		return searchCapabilities{}, fmt.Errorf("catalog: probe search extensions: %w", err)
	}
	defer rows.Close()

	var caps searchCapabilities
	var pgroongaRawSchema string
	for rows.Next() {
		var ext, nsp string
		if err := rows.Scan(&ext, &nsp); err != nil {
			return searchCapabilities{}, fmt.Errorf("catalog: scan search extensions: %w", err)
		}
		quoted := pgx.Identifier{nsp}.Sanitize()
		switch ext {
		case "pgroonga":
			caps.pgroongaSchema = quoted
			pgroongaRawSchema = nsp
		case "pg_trgm":
			caps.pgtrgmSchema = quoted
		}
	}
	if err := rows.Err(); err != nil {
		return searchCapabilities{}, fmt.Errorf("catalog: read search extensions: %w", err)
	}

	if pgroongaRawSchema != "" || caps.pgtrgmSchema != "" {
		var hasCond, hasSearchTermsIdx, hasBodyPGroongaIdx, hasBodyTrgmIdx bool
		if err := s.readPool.QueryRow(ctx, `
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
		`, pgroongaRawSchema, s.rawSchema).Scan(&hasCond, &hasSearchTermsIdx, &hasBodyPGroongaIdx, &hasBodyTrgmIdx); err != nil {
			return searchCapabilities{}, fmt.Errorf("catalog: probe search indexes: %w", err)
		}
		if pgroongaRawSchema != "" {
			caps.pgroongaSearchTermsIdx = hasSearchTermsIdx
			caps.pgroongaBodyIdx = hasBodyPGroongaIdx
			caps.pgroongaUseCondition = hasCond && hasSearchTermsIdx
		}
		if caps.pgtrgmSchema != "" {
			caps.pgtrgmBodyIdx = hasBodyTrgmIdx
		}
	}

	if s.readPool != nil && s.readPool != s.pool && (caps.pgroongaSearchTermsIdx || caps.pgroongaBodyIdx) {
		usePrimary, err := s.probePGroongaReplica(ctx, caps)
		if err != nil {
			// Never cache transient errors.
			return searchCapabilities{}, err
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

	if len(q.ExcludeIDs) > maxLexicalExcludeIDs {
		return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: exclude_ids exceeds %d entries", catalog.ErrInvalid, maxLexicalExcludeIDs)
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
				return catalog.LexicalSearchQuery{}, fmt.Errorf("%w: invalid exclude_id", catalog.ErrInvalid)
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			clean = append(clean, id)
		}
		q.ExcludeIDs = clean
	}
	return q, nil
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

	usesPGroonga := (caps.pgroongaSchema != "" && caps.pgroongaSearchTermsIdx) || caps.pgroongaBodyIdx
	targetPool := s.readPool
	if s.pgroongaForcePrimary.Load() || (usesPGroonga && caps.pgroongaUsePrimary) {
		targetPool = s.pool
	}

	execSearch := s.searchLexicalOnPool
	if s.searchLexicalOnPoolFn != nil {
		execSearch = s.searchLexicalOnPoolFn
	}

	hits, err := execSearch(ctx, targetPool, scope, q, normQ, caps)
	if err != nil && targetPool != s.pool && isPGroongaError(err) {
		s.pgroongaForcePrimary.Store(true)
		return execSearch(ctx, s.pool, scope, q, normQ, caps)
	}
	return hits, err
}

func (s *Store) searchLexicalOnPool(
	ctx context.Context,
	pool *pgxpool.Pool,
	scope string,
	q catalog.LexicalSearchQuery,
	normQ string,
	caps searchCapabilities,
) ([]catalog.LexicalSearchHit, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("catalog: begin search tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	timeoutMS, err := searchStatementTimeoutMS(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = "+strconv.Itoa(timeoutMS)); err != nil {
		return nil, fmt.Errorf("catalog: set search timeout: %w", err)
	}

	tokens := strings.Fields(normQ)
	if len(tokens) > catalog.MaxSearchTokens {
		tokens = tokens[:catalog.MaxSearchTokens]
	}

	useTrgm := caps.pgtrgmSchema != "" && caps.pgtrgmBodyIdx && hasTrgmEligibleToken(tokens)

	baseArgs := []any{scope}
	baseArg := func(v any) string {
		baseArgs = append(baseArgs, v)
		return "$" + strconv.Itoa(len(baseArgs))
	}

	baseWhere := `scope = $1 AND active = true`
	if q.System != "" {
		baseWhere += ` AND system = ` + baseArg(q.System)
	}
	if q.Type != "" {
		baseWhere += ` AND kind = ` + baseArg(q.Type)
	}
	if len(q.Tags) > 0 {
		baseWhere += ` AND tags @> ` + baseArg(q.Tags) + `::text[]`
	}
	if len(q.Creators) > 0 {
		baseWhere += ` AND creators && ` + baseArg(q.Creators) + `::text[]`
	}
	if q.Language != "" {
		baseWhere += ` AND language = ` + baseArg(q.Language)
	}
	if len(q.AllowedAccessTiers) > 0 {
		baseWhere += ` AND (cardinality(access_tiers) = 0 OR access_tiers && ` + baseArg(q.AllowedAccessTiers) + `::text[])`
	}
	if q.Country != "" {
		baseWhere += ` AND NOT (` + baseArg(q.Country) + ` = ANY(blocked_countries))`
	}
	if len(q.ExcludeIDs) > 0 {
		baseWhere += ` AND NOT (id = ANY(` + baseArg(q.ExcludeIDs) + `::text[]))`
	}
	if q.Filter != nil {
		filterSQL, ferr := compileFilterSQL(q.Filter, baseArg)
		if ferr != nil {
			return nil, ferr
		}
		baseWhere += ` AND ` + filterSQL
	}

	perRouteArg := baseArg(perRouteCandidateLimit(q.Limit))

	candidates := make(map[lexicalItemKey]*lexicalCandidate)
	runRoutes := func(routes []string, args []any) error {
		if len(routes) == 0 {
			return nil
		}
		fullSQL := `WITH matched AS (` + strings.Join(routes, ` UNION ALL `) + `),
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

		rows, err := tx.Query(ctx, fullSQL, args...)
		if err != nil {
			return fmt.Errorf("catalog: lexical search: %w", err)
		}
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

	// Phase 1: Fast indexed routes only (GIN search_terms, B-tree norm_title
	// prefix, optional PGroonga search_terms, GIN search_weighted_tsv).
	p1Args := append([]any(nil), baseArgs...)
	p1Arg := func(v any) string {
		p1Args = append(p1Args, v)
		return "$" + strconv.Itoa(len(p1Args))
	}
	normQArg := p1Arg(normQ)
	prefixArg := p1Arg(escapeLikePattern(normQ) + "%")

	var p1Routes []string

	// Route 1: Exact normalized term match (GIN on search_terms).
	p1Routes = append(p1Routes, `(SELECT system, kind, id, 1::int AS route, 1.0::double precision AS raw_score FROM `+s.items+
		` WHERE `+baseWhere+` AND search_terms @> ARRAY[`+normQArg+`::text]`+
		` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)

	// Route 2: Normalized title prefix match (B-tree text_pattern_ops on norm_title).
	p1Routes = append(p1Routes, `(SELECT system, kind, id, 2::int AS route, 1.0::double precision AS raw_score FROM `+s.items+
		` WHERE `+baseWhere+` AND norm_title LIKE `+prefixArg+` ESCAPE E'\\'`+
		` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)

	// Route 4 (optional): PGroonga prefix/term search on search_terms.
	// When pgroonga_condition() and the search_terms index both exist, pass the
	// schema-qualified index_name explicitly (omitting schema_name to avoid an
	// upstream PGroonga 4.1.0 sequential-search bug where GRN_TEXT_SET overwrites
	// schemaName before indexName) so PGroonga applies NormalizerNFKC150
	// ("unify_kana", true) even when PostgreSQL chooses a sequential scan.
	if caps.pgroongaSchema != "" && caps.pgroongaSearchTermsIdx {
		if pgQ := buildPGroongaPrefixQuery(tokens); pgQ != "" {
			pgQArg := p1Arg(pgQ)
			pgExpr := pgQArg
			if caps.pgroongaUseCondition {
				pgExpr = caps.pgroongaSchema + `.pgroonga_condition(query => ` + pgQArg + `, index_name => ` + p1Arg(s.schema+`.catalog_items_search_terms_pgroonga_idx`) + `)`
			}
			p1Routes = append(p1Routes, `(SELECT system, kind, id, 4::int AS route, GREATEST(0.0::double precision, `+caps.pgroongaSchema+`.pgroonga_score(tableoid, ctid)::double precision) AS raw_score FROM `+s.items+
				` WHERE `+baseWhere+` AND search_terms OPERATOR(`+caps.pgroongaSchema+`.&@~) `+pgExpr+
				` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
		}
	}

	// Route 5: Weighted FTS (GIN on search_weighted_tsv).
	if prefixTSQ := buildASCIIPrefixTSQuery(tokens); prefixTSQ != "" {
		tsqArg := p1Arg(prefixTSQ)
		p1Routes = append(p1Routes, `(SELECT system, kind, id, 5::int AS route, ts_rank_cd(search_weighted_tsv, to_tsquery('simple', `+tsqArg+`))::double precision AS raw_score FROM `+s.items+
			` WHERE `+baseWhere+` AND search_weighted_tsv @@ to_tsquery('simple', `+tsqArg+`)`+
			` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
	} else {
		p1Routes = append(p1Routes, `(SELECT system, kind, id, 5::int AS route, ts_rank_cd(search_weighted_tsv, websearch_to_tsquery('simple', `+normQArg+`))::double precision AS raw_score FROM `+s.items+
			` WHERE `+baseWhere+` AND search_weighted_tsv @@ websearch_to_tsquery('simple', `+normQArg+`)`+
			` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
	}

	if err := runRoutes(p1Routes, p1Args); err != nil {
		return nil, err
	}

	preferredLang := q.PreferredLanguage
	if preferredLang == "" {
		preferredLang = q.Language
	}

	// Short-circuit expensive substring (LIKE '%...%') and fuzzy (pg_trgm <<%)
	// fallbacks when Phase 1 already satisfied Limit with higher-tier hits:
	//   - Exact title/alias and prefix hits (score >= 0.84) strictly outrank
	//     both substring_match (<= 0.815) and fuzzy_match (<= 0.495).
	//   - When PGroonga is installed, Route 4 (TokenBigram on search_terms)
	//     already covers title/alias substrings in Phase 1, so >= Limit Phase 1
	//     hits eliminate both Route 3 and Route 6.
	topTierCount := 0
	for _, cand := range candidates {
		score, _ := scoreLexicalCandidate(normQ, tokens, cand.normTitle, cand.namesText, cand.sig, preferredLang, cand.item.Language)
		if score >= 0.84 {
			topTierCount++
		}
	}

	needSub := topTierCount < q.Limit && (!caps.pgroongaSearchTermsIdx || len(candidates) < q.Limit)
	if needSub {
		// Phase 2a: Substring match (PGroonga body_text, CJK body_text, >=3-rune body_text, or short non-CJK names_text).
		p2Args := append([]any(nil), baseArgs...)
		containsArg := "$" + strconv.Itoa(len(p2Args)+1)
		p2Args = append(p2Args, "%"+escapeLikePattern(normQ)+"%")
		subCol := "names_text"
		if caps.pgroongaBodyIdx || hasCJK(normQ) || utf8.RuneCountInString(normQ) >= 3 {
			subCol = "body_text"
		}
		subRoute := `(SELECT system, kind, id, 3::int AS route, 1.0::double precision AS raw_score FROM ` + s.items +
			` WHERE ` + baseWhere + ` AND ` + subCol + ` LIKE ` + containsArg + ` ESCAPE E'\\'` +
			` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT ` + perRouteArg + `)`
		if err := runRoutes([]string{subRoute}, p2Args); err != nil {
			return nil, err
		}
	}

	// Phase 2b: Typo-safe fuzzy match via pg_trgm strict_word_similarity.
	// Fuzzy hits score <= 0.495 and can never outrank any Phase 1/2a hit (>= 0.55),
	// so skip both SET LOCAL and the pg_trgm scan once we already have Limit hits.
	if useTrgm && len(candidates) < q.Limit {
		if _, err := tx.Exec(ctx, "SET LOCAL pg_trgm.strict_word_similarity_threshold = "+trgmStrictWordSimThreshold); err != nil {
			return nil, fmt.Errorf("catalog: set pg_trgm threshold: %w", err)
		}
		trgmArgs := append([]any(nil), baseArgs...)
		trgmNormArg := "$" + strconv.Itoa(len(trgmArgs)+1)
		trgmArgs = append(trgmArgs, normQ)
		trgmRoute := `(SELECT system, kind, id, 6::int AS route, ` + caps.pgtrgmSchema + `.strict_word_similarity(` + trgmNormArg + `, body_text)::double precision AS raw_score FROM ` + s.items +
			` WHERE ` + baseWhere + ` AND ` + trgmNormArg + ` OPERATOR(` + caps.pgtrgmSchema + `.<<%) body_text` +
			` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT ` + perRouteArg + `)`
		if err := runRoutes([]string{trgmRoute}, trgmArgs); err != nil {
			return nil, err
		}
	}

	hits := make([]catalog.LexicalSearchHit, 0, len(candidates))
	for _, cand := range candidates {
		score, reason := scoreLexicalCandidate(
			normQ,
			tokens,
			cand.normTitle,
			cand.namesText,
			cand.sig,
			preferredLang,
			cand.item.Language,
		)
		if score <= 0 {
			continue
		}
		hits = append(hits, catalog.LexicalSearchHit{
			Item:   cand.item,
			Score:  roundLexicalScore(score),
			Reason: reason,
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

	if len(hits) > q.Limit {
		hits = hits[:q.Limit]
	}
	if hits == nil {
		hits = []catalog.LexicalSearchHit{}
	}
	return hits, nil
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
