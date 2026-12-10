package postgres

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/catalog"
)

const (
	defaultSearchStatementTimeoutMS = 2000
	trgmStrictWordSimThreshold      = "0.35"
	maxLexicalExcludeIDs            = 500
	maxPerRouteCandidates           = 500
	minPerRouteCandidates           = 100
)

type searchCapabilities struct {
	pgroongaSchema       string // sanitized SQL identifier when pgroonga is installed
	pgroongaUseCondition bool   // true when pgroonga_condition() and search_terms PGroonga index both exist
	pgtrgmSchema         string // sanitized SQL identifier when pg_trgm is installed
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

	if pgroongaRawSchema != "" {
		var hasCond, hasIdx bool
		if err := s.readPool.QueryRow(ctx, `
			SELECT
				EXISTS (
					SELECT 1 FROM pg_proc p
					JOIN pg_namespace n ON n.oid = p.pronamespace
					WHERE n.nspname = $1 AND p.proname = 'pgroonga_condition'
				),
				EXISTS (
					SELECT 1 FROM pg_indexes
					WHERE schemaname = $2 AND tablename = 'catalog_items' AND indexname = 'catalog_items_search_terms_pgroonga_idx'
				)
		`, pgroongaRawSchema, s.rawSchema).Scan(&hasCond, &hasIdx); err != nil {
			return searchCapabilities{}, fmt.Errorf("catalog: probe pgroonga condition: %w", err)
		}
		caps.pgroongaUseCondition = hasCond && hasIdx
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
		res, berr := s.Browse(ctx, scope, catalog.BrowseQuery{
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
		hits := make([]catalog.LexicalSearchHit, len(res.Items))
		for i, it := range res.Items {
			hits[i] = catalog.LexicalSearchHit{
				Item:   it,
				Score:  1.0,
				Reason: "newest",
			}
		}
		return hits, nil
	}

	caps, err := s.loadSearchCapabilities(ctx)
	if err != nil {
		return nil, err
	}

	tx, err := s.readPool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("catalog: begin search tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	timeoutMS := defaultSearchStatementTimeoutMS
	if deadline, ok := ctx.Deadline(); ok {
		rem := int(time.Until(deadline).Milliseconds())
		if rem <= 0 {
			return nil, context.DeadlineExceeded
		}
		if rem < timeoutMS {
			timeoutMS = rem
		}
	}
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = "+strconv.Itoa(timeoutMS)); err != nil {
		return nil, fmt.Errorf("catalog: set search timeout: %w", err)
	}

	var normQ string
	if err := tx.QueryRow(ctx, "SELECT "+s.schema+".ui_search_normalize($1)", q.Query).Scan(&normQ); err != nil {
		return nil, fmt.Errorf("catalog: normalize search query: %w", err)
	}
	if normQ == "" {
		return []catalog.LexicalSearchHit{}, nil
	}

	tokens := strings.Fields(normQ)
	if len(tokens) > catalog.MaxSearchTokens {
		tokens = tokens[:catalog.MaxSearchTokens]
	}

	useTrgm := caps.pgtrgmSchema != "" && hasTrgmEligibleToken(tokens)
	if useTrgm {
		if _, err := tx.Exec(ctx, "SET LOCAL pg_trgm.strict_word_similarity_threshold = "+trgmStrictWordSimThreshold); err != nil {
			return nil, fmt.Errorf("catalog: set pg_trgm threshold: %w", err)
		}
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	baseWhere := `scope = $1 AND active = true`
	if q.System != "" {
		baseWhere += ` AND system = ` + arg(q.System)
	}
	if q.Type != "" {
		baseWhere += ` AND kind = ` + arg(q.Type)
	}
	if len(q.Tags) > 0 {
		baseWhere += ` AND tags @> ` + arg(q.Tags) + `::text[]`
	}
	if len(q.Creators) > 0 {
		baseWhere += ` AND creators && ` + arg(q.Creators) + `::text[]`
	}
	if q.Language != "" {
		baseWhere += ` AND language = ` + arg(q.Language)
	}
	if len(q.AllowedAccessTiers) > 0 {
		baseWhere += ` AND (cardinality(access_tiers) = 0 OR access_tiers && ` + arg(q.AllowedAccessTiers) + `::text[])`
	}
	if q.Country != "" {
		baseWhere += ` AND NOT (` + arg(q.Country) + ` = ANY(blocked_countries))`
	}
	if len(q.ExcludeIDs) > 0 {
		baseWhere += ` AND NOT (id = ANY(` + arg(q.ExcludeIDs) + `::text[]))`
	}
	if q.Filter != nil {
		filterSQL, ferr := compileFilterSQL(q.Filter, arg)
		if ferr != nil {
			return nil, ferr
		}
		baseWhere += ` AND ` + filterSQL
	}

	perRoute := q.Limit * 4
	if perRoute < minPerRouteCandidates {
		perRoute = minPerRouteCandidates
	}
	if perRoute > maxPerRouteCandidates {
		perRoute = maxPerRouteCandidates
	}
	perRouteArg := arg(perRoute)

	normQArg := arg(normQ)
	prefixArg := arg(escapeLikePattern(normQ) + "%")
	containsArg := arg("%" + escapeLikePattern(normQ) + "%")

	var routes []string

	// Route 1: Exact normalized term match (GIN on search_terms).
	routes = append(routes, `(SELECT system, kind, id, 1::int AS route, 1.0::double precision AS raw_score FROM `+s.items+
		` WHERE `+baseWhere+` AND search_terms @> ARRAY[`+normQArg+`::text]`+
		` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)

	// Route 2: Normalized title prefix match (B-tree text_pattern_ops on norm_title).
	routes = append(routes, `(SELECT system, kind, id, 2::int AS route, 1.0::double precision AS raw_score FROM `+s.items+
		` WHERE `+baseWhere+` AND norm_title LIKE `+prefixArg+` ESCAPE E'\\'`+
		` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)

	// Route 4 (optional): PGroonga prefix/term search on search_terms.
	// When pgroonga_condition() and the search_terms index both exist, pass the
	// schema-qualified index_name explicitly (omitting schema_name to avoid an
	// upstream PGroonga 4.1.0 sequential-search bug where GRN_TEXT_SET overwrites
	// schemaName before indexName) so PGroonga applies NormalizerNFKC150
	// ("unify_kana", true) even when PostgreSQL chooses a sequential scan.
	if caps.pgroongaSchema != "" {
		if pgQ := buildPGroongaPrefixQuery(tokens); pgQ != "" {
			pgQArg := arg(pgQ)
			pgExpr := pgQArg
			if caps.pgroongaUseCondition {
				pgExpr = caps.pgroongaSchema + `.pgroonga_condition(query => ` + pgQArg + `, index_name => ` + arg(s.schema+`.catalog_items_search_terms_pgroonga_idx`) + `)`
			}
			routes = append(routes, `(SELECT system, kind, id, 4::int AS route, GREATEST(0.0::double precision, `+caps.pgroongaSchema+`.pgroonga_score(tableoid, ctid)::double precision) AS raw_score FROM `+s.items+
				` WHERE `+baseWhere+` AND search_terms OPERATOR(`+caps.pgroongaSchema+`.&@~) `+pgExpr+
				` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
		}
	}

	// Route 3: Substring match (PGroonga body_text, CJK body_text, >=3-rune body_text, or short non-CJK names_text).
	subCol := "names_text"
	if caps.pgroongaSchema != "" || hasCJK(normQ) || utf8.RuneCountInString(normQ) >= 3 {
		subCol = "body_text"
	}
	routes = append(routes, `(SELECT system, kind, id, 3::int AS route, 1.0::double precision AS raw_score FROM `+s.items+
		` WHERE `+baseWhere+` AND `+subCol+` LIKE `+containsArg+` ESCAPE E'\\'`+
		` ORDER BY published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)

	// Route 5: Weighted FTS (GIN on search_weighted_tsv).
	if prefixTSQ := buildASCIIPrefixTSQuery(tokens); prefixTSQ != "" {
		tsqArg := arg(prefixTSQ)
		routes = append(routes, `(SELECT system, kind, id, 5::int AS route, ts_rank_cd(search_weighted_tsv, to_tsquery('simple', `+tsqArg+`))::double precision AS raw_score FROM `+s.items+
			` WHERE `+baseWhere+` AND search_weighted_tsv @@ to_tsquery('simple', `+tsqArg+`)`+
			` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
	} else {
		routes = append(routes, `(SELECT system, kind, id, 5::int AS route, ts_rank_cd(search_weighted_tsv, websearch_to_tsquery('simple', `+normQArg+`))::double precision AS raw_score FROM `+s.items+
			` WHERE `+baseWhere+` AND search_weighted_tsv @@ websearch_to_tsquery('simple', `+normQArg+`)`+
			` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
	}

	// Route 6 (optional): Typo-safe fuzzy match via pg_trgm strict_word_similarity.
	if useTrgm {
		routes = append(routes, `(SELECT system, kind, id, 6::int AS route, `+caps.pgtrgmSchema+`.strict_word_similarity(`+normQArg+`, body_text)::double precision AS raw_score FROM `+s.items+
			` WHERE `+baseWhere+` AND `+normQArg+` OPERATOR(`+caps.pgtrgmSchema+`.<<%) body_text`+
			` ORDER BY raw_score DESC, published_at DESC NULLS LAST, updated_at DESC LIMIT `+perRouteArg+`)`)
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
		return nil, fmt.Errorf("catalog: lexical search: %w", err)
	}
	defer rows.Close()

	preferredLang := q.PreferredLanguage
	if preferredLang == "" {
		preferredLang = q.Language
	}

	var hits []catalog.LexicalSearchHit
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
			return nil, fmt.Errorf("catalog: scan search hit: %w", err)
		}

		score, reason := scoreLexicalCandidate(
			normQ,
			tokens,
			normTitle,
			namesText,
			lexicalSignals{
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
			preferredLang,
			it.Language,
		)
		if score <= 0 {
			continue
		}
		hits = append(hits, catalog.LexicalSearchHit{
			Item:   it,
			Score:  roundLexicalScore(score),
			Reason: reason,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("catalog: iterate search hits: %w", err)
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
