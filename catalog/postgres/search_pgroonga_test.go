package postgres

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/catalog"
)

func TestPGroongaSearch(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL catalog tests")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}

	var hasPGroonga bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pgroonga')`).Scan(&hasPGroonga); err != nil {
		pool.Close()
		t.Fatalf("check pg_available_extensions: %v", err)
	}
	if !hasPGroonga {
		pool.Close()
		t.Skip("pgroonga extension is not available on this PostgreSQL server")
	}

	if _, err := pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pgroonga`); err != nil {
		pool.Close()
		t.Fatalf("CREATE EXTENSION pgroonga: %v", err)
	}
	if _, err := pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_trgm`); err != nil {
		pool.Close()
		t.Fatalf("CREATE EXTENSION pg_trgm: %v", err)
	}

	schema := "crm_pgr_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		dropCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(dropCtx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})

	if err := Migrate(ctx, pool, schema); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := Validate(ctx, pool, schema); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	// Verify both PGroonga indexes and pg_trgm index were created by migration 0003.
	for _, idxName := range []string{
		"catalog_items_search_terms_pgroonga_idx",
		"catalog_items_body_pgroonga_idx",
		"catalog_items_body_trgm_idx",
	} {
		var exists bool
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM pg_indexes
				WHERE schemaname = $1 AND tablename = 'catalog_items' AND indexname = $2
			)
		`, schema, idxName).Scan(&exists); err != nil {
			t.Fatalf("check index %s: %v", idxName, err)
		}
		if !exists {
			t.Fatalf("expected index %s to exist in schema %s", idxName, schema)
		}
	}

	// Verify the search_terms PGroonga index kept NormalizerNFKC150 with unify_kana.
	var searchTermsIdxDef string
	if err := pool.QueryRow(ctx, `
		SELECT indexdef FROM pg_indexes
		WHERE schemaname = $1 AND tablename = 'catalog_items' AND indexname = 'catalog_items_search_terms_pgroonga_idx'
	`, schema).Scan(&searchTermsIdxDef); err != nil {
		t.Fatalf("read search_terms pgroonga indexdef: %v", err)
	}
	if !strings.Contains(searchTermsIdxDef, "NormalizerNFKC150") || !strings.Contains(searchTermsIdxDef, "unify_kana") {
		t.Fatalf("expected NormalizerNFKC150(unify_kana) on search_terms pgroonga index, got: %s", searchTermsIdxDef)
	}

	st, err := New(pool, Config{Schema: schema})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	caps, err := st.loadSearchCapabilities(ctx)
	if err != nil {
		t.Fatalf("loadSearchCapabilities: %v", err)
	}
	if caps.pgroongaSchema == "" || !caps.pgroongaSearchTermsIdx || !caps.pgroongaBodyIdx || !caps.pgroongaUseCondition || caps.pgtrgmSchema == "" || !caps.pgtrgmBodyIdx {
		t.Fatalf("expected pgroonga (+ search_terms/body indexes + pgroonga_condition) and pg_trgm (+ body index) capabilities, got %+v", caps)
	}

	// Verify ui_search_normalize folds Latin diacritics without corrupting Japanese dakuten.
	var normLatin, normGa, normKa string
	if err := pool.QueryRow(ctx, `
		SELECT `+pgx.Identifier{schema}.Sanitize()+`.ui_search_normalize('Café Crème Pokémon'),
		       `+pgx.Identifier{schema}.Sanitize()+`.ui_search_normalize('がんばる'),
		       `+pgx.Identifier{schema}.Sanitize()+`.ui_search_normalize('かんばる')
	`).Scan(&normLatin, &normGa, &normKa); err != nil {
		t.Fatalf("ui_search_normalize check: %v", err)
	}
	if normLatin != "cafe creme pokemon" {
		t.Fatalf("ui_search_normalize(Latin) = %q, want %q", normLatin, "cafe creme pokemon")
	}
	if normGa != "がんばる" || normKa != "かんばる" || normGa == normKa {
		t.Fatalf("dakuten corrupted: ga=%q ka=%q", normGa, normKa)
	}

	t1 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	items := []catalog.Item{
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "kana_naruto",
			Title:       "ナルト 疾風伝",
			Aliases:     []string{"NARUTO Shippuden"},
			Description: "忍者アクション作品",
			Tags:        []string{"ninja", "shonen"},
			Language:    "ja",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "dakuten_ga",
			Title:       "がんばる冒険",
			Description: "元気な物語",
			Language:    "ja",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "dakuten_ka",
			Title:       "かんばる冒険",
			Description: "静かな物語",
			Language:    "ja",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "cjk_kanji",
			Title:       "進撃の巨人外伝",
			Language:    "ja",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "cjk_hanzi",
			Title:       "星際迷航傳奇",
			Language:    "zh",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "cjk_hangul",
			Title:       "별빛 모험 이야기",
			Language:    "ko",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "diacritic_cafe",
			Title:       "Café Crème Pokémon",
			Language:    "fr",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "syntax_chars",
			Title:       `Star+Wars (Episode-1) OR "New"`,
			Description: "Sci-fi classic with punctuation",
			Language:    "en",
			PublishedAt: &t1,
			Active:      true,
		},
		// Tier ordering & pg_trgm typo fixture.
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "tier_exact_title",
			Title:       "Constellation",
			Language:    "en",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "tier_exact_alias",
			Title:       "Night Sky Atlas",
			Aliases:     []string{"Constellation"},
			Language:    "en",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "tier_prefix",
			Title:       "Constellation Chronicles",
			Language:    "en",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "tier_substring",
			Title:       "The Constellation Saga",
			Language:    "en",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "tier_lexical",
			Title:       "Deep Space Guide",
			Description: "Exploring every major constellation in the northern sky",
			Language:    "en",
			PublishedAt: &t1,
			Active:      true,
		},
	}
	if err := st.Upsert(ctx, "pgr-site", items...); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	hasID := func(hits []catalog.LexicalSearchHit, id string) (catalog.LexicalSearchHit, bool) {
		for _, h := range hits {
			if h.Item.ID == id {
				return h, true
			}
		}
		return catalog.LexicalSearchHit{}, false
	}

	// 1. Hiragana <-> Katakana unification via PGroonga NormalizerNFKC150("unify_kana", true):
	// searching Hiragana "なると" MUST match Katakana "ナルト 疾風伝".
	kanaHits, err := st.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "なると", Limit: 10})
	if err != nil {
		t.Fatalf("SearchLexical(なると): %v", err)
	}
	if _, ok := hasID(kanaHits, "kana_naruto"); !ok {
		t.Fatalf("expected Hiragana query なると to match Katakana item kana_naruto, got %+v", kanaHits)
	}

	// 2. Dakuten preservation: searching "がんばる" matches dakuten_ga and MUST NOT match dakuten_ka.
	gaHits, err := st.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "がんばる", Limit: 10})
	if err != nil {
		t.Fatalf("SearchLexical(がんばる): %v", err)
	}
	if _, ok := hasID(gaHits, "dakuten_ga"); !ok {
		t.Fatalf("expected dakuten_ga for query がんばる, got %+v", gaHits)
	}
	if _, ok := hasID(gaHits, "dakuten_ka"); ok {
		t.Fatalf("did not expect dakuten_ka to match がんばる (dakuten must be preserved): %+v", gaHits)
	}

	// 3. CJK substring matches across Kanji, Hanzi, and Hangul.
	for _, tc := range []struct {
		query string
		want  string
	}{
		{"巨人", "cjk_kanji"},
		{"迷航", "cjk_hanzi"},
		{"모험", "cjk_hangul"},
	} {
		hits, err := st.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: tc.query, Limit: 10})
		if err != nil {
			t.Fatalf("SearchLexical(%q): %v", tc.query, err)
		}
		if _, ok := hasID(hits, tc.want); !ok {
			t.Fatalf("expected %s for CJK substring query %q, got %+v", tc.want, tc.query, hits)
		}
	}

	// 4. Latin diacritic folding.
	latinHits, err := st.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "cafe creme pokemon", Limit: 10})
	if err != nil {
		t.Fatalf("SearchLexical(latin): %v", err)
	}
	if h, ok := hasID(latinHits, "diacritic_cafe"); !ok || h.Reason != "exact_title" {
		t.Fatalf("expected exact_title match on diacritic_cafe, got %+v", latinHits)
	}

	// 5. Groonga syntax character safety (OR, -, +, ", (, ), :, ~, \) must never error.
	for _, nasty := range []string{
		`naruto OR bleach`,
		`-ninja +star`,
		`"unclosed quote (`,
		`(foo) :bar ~baz \qux`,
		`OR - + " (`,
		`Star+Wars (Episode-1) OR "New"`,
	} {
		if _, err := st.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: nasty, Limit: 10}); err != nil {
			t.Fatalf("SearchLexical(%q) failed on Groonga syntax chars: %v", nasty, err)
		}
	}

	// 6. pg_trgm typo matching ("constelation" -> missing one 'l') triggers fuzzy_match.
	typoHits, err := st.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "constelation", Limit: 10})
	if err != nil {
		t.Fatalf("SearchLexical(typo): %v", err)
	}
	if h, ok := hasID(typoHits, "tier_exact_title"); !ok || h.Reason != "fuzzy_match" {
		t.Fatalf("expected pg_trgm fuzzy_match on tier_exact_title for typo query, got %+v", typoHits)
	}

	// 7. Deterministic non-overlapping tier ordering:
	// exact_title > exact_alias > prefix_match > substring_match > lexical_match.
	tierHits, err := st.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "constellation", Limit: 10})
	if err != nil {
		t.Fatalf("SearchLexical(constellation): %v", err)
	}
	wantOrder := []struct {
		id     string
		reason string
	}{
		{"tier_exact_title", "exact_title"},
		{"tier_exact_alias", "exact_alias"},
		{"tier_prefix", "prefix_match"},
		{"tier_substring", "substring_match"},
		{"tier_lexical", "lexical_match"},
	}
	if len(tierHits) < len(wantOrder) {
		t.Fatalf("expected at least %d tier hits, got %d (%+v)", len(wantOrder), len(tierHits), tierHits)
	}
	for i, w := range wantOrder {
		if tierHits[i].Item.ID != w.id || tierHits[i].Reason != w.reason {
			t.Fatalf("tier[%d] = (%s, %s, %.4f), want (%s, %s); full=%+v",
				i, tierHits[i].Item.ID, tierHits[i].Reason, tierHits[i].Score, w.id, w.reason, tierHits)
		}
		if i > 0 && tierHits[i].Score >= tierHits[i-1].Score {
			t.Fatalf("tier scores must strictly decrease: tier[%d]=%.4f >= tier[%d]=%.4f",
				i, tierHits[i].Score, i-1, tierHits[i-1].Score)
		}
	}

	// 8. Empty-query Browse + FacetCounts + Offset pagination under PGroonga schema.
	br, err := st.Browse(ctx, "pgr-site", catalog.BrowseQuery{
		Sort:            "title",
		Limit:           3,
		Offset:          0,
		FacetsRequested: []string{"language", "kind"},
	})
	if err != nil {
		t.Fatalf("Browse on PGroonga store: %v", err)
	}
	if br.Total < 5 || len(br.Items) != 3 || len(br.FacetCounts["kind"]) == 0 {
		t.Fatalf("Browse on PGroonga store unexpected: total=%d len=%d facets=%+v", br.Total, len(br.Items), br.FacetCounts)
	}

	// 9. Dropping PGroonga / pg_trgm indexes gates Routes 3(body), 4(&@~), and 6(<<%) safely.
	t.Run("missing PGroonga indexes gate routes safely", func(t *testing.T) {
		guardSchema := "crm_pgr_guard_" + strings.ToLower(rand.Text())
		t.Cleanup(func() {
			dropCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _ = pool.Exec(dropCtx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{guardSchema}.Sanitize()+` CASCADE`)
		})
		if err := Migrate(ctx, pool, guardSchema); err != nil {
			t.Fatalf("Migrate guardSchema: %v", err)
		}
		qSchema := pgx.Identifier{guardSchema}.Sanitize()
		for _, idx := range []string{
			"catalog_items_search_terms_pgroonga_idx",
			"catalog_items_body_pgroonga_idx",
			"catalog_items_body_trgm_idx",
		} {
			if _, err := pool.Exec(ctx, `DROP INDEX `+qSchema+`.`+idx); err != nil {
				t.Fatalf("DROP INDEX %s: %v", idx, err)
			}
		}
		guardStore, err := New(pool, Config{Schema: guardSchema})
		if err != nil {
			t.Fatalf("New guardStore: %v", err)
		}
		if err := guardStore.Upsert(ctx, "guard-site", items...); err != nil {
			t.Fatalf("Upsert guardStore: %v", err)
		}
		gcaps, err := guardStore.loadSearchCapabilities(ctx)
		if err != nil {
			t.Fatalf("loadSearchCapabilities guardStore: %v", err)
		}
		if gcaps.pgroongaSchema == "" || gcaps.pgroongaSearchTermsIdx || gcaps.pgroongaBodyIdx || gcaps.pgroongaUseCondition || gcaps.pgtrgmSchema == "" || gcaps.pgtrgmBodyIdx {
			t.Fatalf("expected all 3 index-gated flags false when indexes dropped, got %+v", gcaps)
		}
		// Standard GIN/B-tree/FTS routes still serve exact/prefix queries cleanly.
		hits, err := guardStore.SearchLexical(ctx, "guard-site", catalog.LexicalSearchQuery{Query: "constellation", Limit: 10})
		if err != nil {
			t.Fatalf("SearchLexical without PGroonga indexes: %v", err)
		}
		if _, ok := hasID(hits, "tier_exact_title"); !ok {
			t.Fatalf("expected tier_exact_title via non-PGroonga routes, got %+v", hits)
		}
	})

	// 10. Read-replica routing with PGroonga: proactive probe, primary routing
	// when pgroongaUsePrimary is true, and runtime self-healing fallback.
	t.Run("read-replica PGroonga primary fallback", func(t *testing.T) {
		primaryPool, readPool, primaryTracer, readTracer := openTracedPrimaryAndReadPools(t, url)

		// Healthy readPool (non-recovery server with working PGroonga index) passes probe and serves SearchLexical on readPool.
		healthyStore, err := New(primaryPool, Config{Schema: schema, ReadPool: readPool})
		if err != nil {
			t.Fatalf("New healthyStore: %v", err)
		}
		healthyCaps, err := healthyStore.loadSearchCapabilities(ctx)
		if err != nil {
			t.Fatalf("loadSearchCapabilities healthyStore: %v", err)
		}
		if healthyCaps.pgroongaUsePrimary {
			t.Fatalf("expected healthy PGroonga readPool to keep pgroongaUsePrimary=false, got %+v", healthyCaps)
		}
		pBefore := primaryTracer.Count()
		rBefore := readTracer.Count()
		hits, err := healthyStore.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "なると", Limit: 10})
		if err != nil {
			t.Fatalf("healthyStore SearchLexical: %v", err)
		}
		if _, ok := hasID(hits, "kana_naruto"); !ok {
			t.Fatalf("expected kana_naruto from healthy PGroonga readPool, got %+v", hits)
		}
		if primaryTracer.Count()-pBefore != 0 || readTracer.Count()-rBefore <= 0 {
			t.Fatalf("expected healthy PGroonga SearchLexical on readPool only: primaryDelta=%d readDelta=%d",
				primaryTracer.Count()-pBefore, readTracer.Count()-rBefore)
		}

		// When pgroongaUsePrimary is true (e.g., replica without PGroonga WAL),
		// SearchLexical routes to primary while Browse/ListByIDs stay on readPool.
		primaryRoutedStore, err := New(primaryPool, Config{Schema: schema, ReadPool: readPool})
		if err != nil {
			t.Fatalf("New primaryRoutedStore: %v", err)
		}
		routedCaps := healthyCaps
		routedCaps.pgroongaUsePrimary = true
		primaryRoutedStore.capsMu.Lock()
		primaryRoutedStore.caps = routedCaps
		primaryRoutedStore.capsChecked = true
		primaryRoutedStore.capsMu.Unlock()

		pBefore = primaryTracer.Count()
		rBefore = readTracer.Count()
		hits, err = primaryRoutedStore.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "なると", Limit: 10})
		if err != nil {
			t.Fatalf("primaryRoutedStore SearchLexical: %v", err)
		}
		if _, ok := hasID(hits, "kana_naruto"); !ok {
			t.Fatalf("expected kana_naruto from primaryPool, got %+v", hits)
		}
		if primaryTracer.Count()-pBefore <= 0 || readTracer.Count()-rBefore != 0 {
			t.Fatalf("expected SearchLexical on primaryPool only when pgroongaUsePrimary=true: primaryDelta=%d readDelta=%d",
				primaryTracer.Count()-pBefore, readTracer.Count()-rBefore)
		}

		pBefore = primaryTracer.Count()
		rBefore = readTracer.Count()
		br, err := primaryRoutedStore.Browse(ctx, "pgr-site", catalog.BrowseQuery{Limit: 3})
		if err != nil || len(br.Items) != 3 {
			t.Fatalf("primaryRoutedStore Browse failed: res=%+v err=%v", br, err)
		}
		if primaryTracer.Count()-pBefore != 0 || readTracer.Count()-rBefore <= 0 {
			t.Fatalf("expected Browse on readPool only: primaryDelta=%d readDelta=%d",
				primaryTracer.Count()-pBefore, readTracer.Count()-rBefore)
		}

		pBefore = primaryTracer.Count()
		rBefore = readTracer.Count()
		byIDs, err := primaryRoutedStore.ListByIDs(ctx, "pgr-site", []string{"kana_naruto"}, catalog.ListFilter{ActiveOnly: true})
		if err != nil || len(byIDs) != 1 {
			t.Fatalf("primaryRoutedStore ListByIDs failed: items=%+v err=%v", byIDs, err)
		}
		if primaryTracer.Count()-pBefore != 0 || readTracer.Count()-rBefore <= 0 {
			t.Fatalf("expected ListByIDs on readPool only: primaryDelta=%d readDelta=%d",
				primaryTracer.Count()-pBefore, readTracer.Count()-rBefore)
		}

		// Runtime self-healing fallback: simulated PGroonga lookup failure on readPool
		// flips pgroongaForcePrimary and retries once on primaryPool with real PGroonga query.
		fallbackStore, err := New(primaryPool, Config{Schema: schema, ReadPool: readPool})
		if err != nil {
			t.Fatalf("New fallbackStore: %v", err)
		}
		if _, err := fallbackStore.loadSearchCapabilities(ctx); err != nil {
			t.Fatalf("loadSearchCapabilities fallbackStore: %v", err)
		}
		var readCalls, primaryCalls atomic.Int64
		fallbackStore.searchLexicalOnPoolFn = func(ctx context.Context, pool *pgxpool.Pool, scope string, q catalog.LexicalSearchQuery, normQ string, caps searchCapabilities) ([]catalog.LexicalSearchHit, error) {
			if pool == readPool {
				readCalls.Add(1)
				return nil, fmt.Errorf("catalog: lexical search: %w", &pgconn.PgError{
					Severity: "ERROR",
					Code:     "XX000",
					Message:  "pgroonga: PGrnLookupWithSize: object isn't found: <Sources92859>",
				})
			}
			primaryCalls.Add(1)
			return fallbackStore.searchLexicalOnPool(ctx, pool, scope, q, normQ, caps)
		}

		hits, err = fallbackStore.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "なると", Limit: 10})
		if err != nil {
			t.Fatalf("fallbackStore SearchLexical failed: %v", err)
		}
		if _, ok := hasID(hits, "kana_naruto"); !ok {
			t.Fatalf("expected kana_naruto via primary retry, got %+v", hits)
		}
		if !fallbackStore.pgroongaForcePrimary.Load() || readCalls.Load() != 1 || primaryCalls.Load() != 1 {
			t.Fatalf("unexpected fallback state: latched=%v readCalls=%d primaryCalls=%d",
				fallbackStore.pgroongaForcePrimary.Load(), readCalls.Load(), primaryCalls.Load())
		}

		// Next SearchLexical goes directly to primaryPool without hitting readPool.
		hits, err = fallbackStore.SearchLexical(ctx, "pgr-site", catalog.LexicalSearchQuery{Query: "がんばる", Limit: 10})
		if err != nil {
			t.Fatalf("fallbackStore second SearchLexical failed: %v", err)
		}
		if _, ok := hasID(hits, "dakuten_ga"); !ok {
			t.Fatalf("expected dakuten_ga via latched primary, got %+v", hits)
		}
		if readCalls.Load() != 1 || primaryCalls.Load() != 2 {
			t.Fatalf("expected latched search to skip readPool: readCalls=%d primaryCalls=%d",
				readCalls.Load(), primaryCalls.Load())
		}
	})
}
