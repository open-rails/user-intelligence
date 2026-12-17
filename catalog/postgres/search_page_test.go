package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/catalog"
)

func TestIsReplicaFallbackError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "pgx ErrNoRows", err: pgx.ErrNoRows, want: false},
		{name: "context canceled", err: context.Canceled, want: false},
		{name: "catalog ErrInvalid", err: fmt.Errorf("%w: bad", catalog.ErrInvalid), want: false},
		{
			name: "pgroonga lookup error stays on permanent latch",
			err: &pgconn.PgError{
				Severity: "ERROR",
				Code:     "XX000",
				Message:  "pgroonga: PGrnLookupWithSize: object isn't found: <Sources92859>",
			},
			want: false,
		},
		{
			name: "pgroonga generic string stays on permanent latch",
			err:  errors.New("pgroonga: failed to open index"),
			want: false,
		},
		{
			name: "40001 recovery conflict",
			err: fmt.Errorf("catalog: browse: %w", &pgconn.PgError{
				Severity: "ERROR",
				Code:     "40001",
				Message:  "canceling statement due to conflict with recovery",
			}),
			want: true,
		},
		{
			name: "57P01 admin shutdown",
			err: &pgconn.PgError{
				Severity: "FATAL",
				Code:     "57P01",
				Message:  "terminating connection due to administrator command",
			},
			want: true,
		},
		{
			name: "57P02 crash shutdown",
			err: &pgconn.PgError{
				Severity: "FATAL",
				Code:     "57P02",
				Message:  "terminating connection due to crash of another server process",
			},
			want: true,
		},
		{
			name: "57P03 cannot connect now",
			err: &pgconn.PgError{
				Severity: "FATAL",
				Code:     "57P03",
				Message:  "the database system is starting up",
			},
			want: true,
		},
		{
			name: "57014 statement timeout or recovery cancel",
			err: fmt.Errorf("catalog: lexical search: %w", &pgconn.PgError{
				Severity: "ERROR",
				Code:     "57014",
				Message:  "canceling statement due to statement timeout",
			}),
			want: true,
		},
		{
			name: "08006 connection failure",
			err: &pgconn.PgError{
				Severity: "ERROR",
				Code:     "08006",
				Message:  "connection failure",
			},
			want: true,
		},
		{
			name: "53300 too many connections",
			err: &pgconn.PgError{
				Severity: "FATAL",
				Code:     "53300",
				Message:  "sorry, too many clients already",
			},
			want: true,
		},
		{
			name: "42P01 undefined table is not fallback",
			err: &pgconn.PgError{
				Severity: "ERROR",
				Code:     "42P01",
				Message:  `relation "crm.catalog_items" does not exist`,
			},
			want: false,
		},
		{
			name: "42601 syntax error is not fallback",
			err: &pgconn.PgError{
				Severity: "ERROR",
				Code:     "42601",
				Message:  "syntax error at or near",
			},
			want: false,
		},
		{
			name: "22P02 invalid input syntax is not fallback",
			err: &pgconn.PgError{
				Severity: "ERROR",
				Code:     "22P02",
				Message:  "invalid input syntax",
			},
			want: false,
		},
		{name: "io.EOF", err: fmt.Errorf("read: %w", io.EOF), want: true},
		{name: "io.ErrUnexpectedEOF", err: fmt.Errorf("read: %w", io.ErrUnexpectedEOF), want: true},
		{name: "net.ErrClosed", err: fmt.Errorf("conn: %w", net.ErrClosed), want: true},
		{name: "pgconn.ErrConnClosed", err: fmt.Errorf("exec: %w", pgconn.ErrConnClosed), want: true},
		{name: "ECONNREFUSED", err: fmt.Errorf("dial: %w", syscall.ECONNREFUSED), want: true},
		{name: "ECONNRESET", err: fmt.Errorf("read: %w", syscall.ECONNRESET), want: true},
		{name: "EPIPE", err: fmt.Errorf("write: %w", syscall.EPIPE), want: true},
		{
			name: "net.OpError",
			err:  &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("i/o timeout")},
			want: true,
		},
		{name: "puddle closed pool text", err: errors.New("catalog: list: closed pool"), want: true},
		{name: "unrelated plain error", err: errors.New("some custom application error"), want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isReplicaFallbackError(tc.err); got != tc.want {
				t.Fatalf("isReplicaFallbackError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestWithReadFallbackAndCooldown(t *testing.T) {
	primary := new(pgxpool.Pool)
	replica := new(pgxpool.Pool)
	curTime := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

	st := &Store{
		pool:     primary,
		readPool: replica,
		now:      func() time.Time { return curTime },
	}

	// 1. Transient error on replica retries once on primary and trips 30s cooldown.
	var replicaCalls, primaryCalls int
	got, err := withReadFallback(t.Context(), st, func(pool *pgxpool.Pool) (string, error) {
		if pool == replica {
			replicaCalls++
			return "", &pgconn.PgError{Code: "40001", Message: "canceling statement due to conflict with recovery"}
		}
		primaryCalls++
		return "from-primary", nil
	})
	if err != nil || got != "from-primary" {
		t.Fatalf("withReadFallback = (%q, %v), want (from-primary, nil)", got, err)
	}
	if replicaCalls != 1 || primaryCalls != 1 {
		t.Fatalf("calls = (replica=%d, primary=%d), want (1, 1)", replicaCalls, primaryCalls)
	}
	if st.pgroongaForcePrimary.Load() {
		t.Fatal("transient replica error must NOT set permanent pgroongaForcePrimary latch")
	}
	if !st.replicaInCooldown() {
		t.Fatal("expected replica to be in cooldown immediately after transient error")
	}

	// 2. Subsequent reads within 30s bypass replica directly to primary.
	curTime = curTime.Add(15 * time.Second)
	got, err = withReadFallback(t.Context(), st, func(pool *pgxpool.Pool) (string, error) {
		if pool == replica {
			replicaCalls++
			return "from-replica", nil
		}
		primaryCalls++
		return "from-primary-cooldown", nil
	})
	if err != nil || got != "from-primary-cooldown" || replicaCalls != 1 || primaryCalls != 2 {
		t.Fatalf("during cooldown: got=%q err=%v replica=%d primary=%d", got, err, replicaCalls, primaryCalls)
	}

	// 3. After 30s cooldown expires, reads resume routing to replica.
	curTime = curTime.Add(16 * time.Second) // +31s total
	if st.replicaInCooldown() {
		t.Fatal("expected replica cooldown to expire after 30s")
	}
	got, err = withReadFallback(t.Context(), st, func(pool *pgxpool.Pool) (string, error) {
		if pool == replica {
			replicaCalls++
			return "from-replica-recovered", nil
		}
		primaryCalls++
		return "from-primary", nil
	})
	if err != nil || got != "from-replica-recovered" || replicaCalls != 2 || primaryCalls != 2 {
		t.Fatalf("after cooldown: got=%q err=%v replica=%d primary=%d", got, err, replicaCalls, primaryCalls)
	}

	// 4. Non-fallback error (42P01) neither retries on primary nor trips cooldown.
	_, err = withReadFallback(t.Context(), st, func(pool *pgxpool.Pool) (string, error) {
		if pool == replica {
			replicaCalls++
			return "", &pgconn.PgError{Code: "42P01", Message: "undefined table"}
		}
		primaryCalls++
		return "unexpected-primary", nil
	})
	if err == nil || replicaCalls != 3 || primaryCalls != 2 || st.replicaInCooldown() {
		t.Fatalf("42P01 should not retry or trip cooldown: err=%v replica=%d primary=%d cooldown=%v",
			err, replicaCalls, primaryCalls, st.replicaInCooldown())
	}

	// 5. Caller-canceled context must NOT retry on primary or trip cooldown.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = withReadFallback(canceledCtx, st, func(pool *pgxpool.Pool) (string, error) {
		if pool == replica {
			replicaCalls++
			return "", io.ErrUnexpectedEOF
		}
		primaryCalls++
		return "unexpected-primary", nil
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) || replicaCalls != 4 || primaryCalls != 2 || st.replicaInCooldown() {
		t.Fatalf("canceled ctx should not retry: err=%v replica=%d primary=%d cooldown=%v",
			err, replicaCalls, primaryCalls, st.replicaInCooldown())
	}

	// 6. Internal query timeout (context.DeadlineExceeded with live parent ctx) DOES retry on primary.
	got, err = withReadFallback(t.Context(), st, func(pool *pgxpool.Pool) (string, error) {
		if pool == replica {
			replicaCalls++
			return "", fmt.Errorf("catalog: browse: %w", context.DeadlineExceeded)
		}
		primaryCalls++
		return "primary-after-internal-timeout", nil
	})
	if err != nil || got != "primary-after-internal-timeout" || replicaCalls != 5 || primaryCalls != 3 || !st.replicaInCooldown() {
		t.Fatalf("internal timeout fallback unexpected: got=%q err=%v replica=%d primary=%d cooldown=%v",
			got, err, replicaCalls, primaryCalls, st.replicaInCooldown())
	}
}

func TestSearchLexicalDualFallbackPGroongaVsTransient(t *testing.T) {
	primary := new(pgxpool.Pool)
	replica := new(pgxpool.Pool)

	t.Run("transient 57014 retries on primary with cooldown without latching pgroongaForcePrimary", func(t *testing.T) {
		curTime := time.Date(2026, 12, 17, 13, 0, 0, 0, time.UTC)
		st := &Store{
			pool:        primary,
			readPool:    replica,
			schema:      `"crm"`,
			rawSchema:   "crm",
			items:       `"crm".catalog_items`,
			now:         func() time.Time { return curTime },
			capsChecked: true,
		}
		var readCalls, primaryCalls atomic.Int64
		st.searchLexicalPageOnPoolFn = func(_ context.Context, pool *pgxpool.Pool, _ string, _ catalog.LexicalSearchQuery, _ string, _ searchCapabilities) (catalog.LexicalSearchResult, error) {
			if pool == replica {
				readCalls.Add(1)
				if readCalls.Load() == 1 {
					return catalog.LexicalSearchResult{}, fmt.Errorf("catalog: lexical search: %w", &pgconn.PgError{
						Code:    "57014",
						Message: "canceling statement due to conflict with recovery",
					})
				}
				return catalog.LexicalSearchResult{
					Hits:  []catalog.LexicalSearchHit{{Item: catalog.Item{ID: "from_replica"}, Score: 1}},
					Total: 1,
				}, nil
			}
			primaryCalls.Add(1)
			return catalog.LexicalSearchResult{
				Hits:  []catalog.LexicalSearchHit{{Item: catalog.Item{ID: "from_primary"}, Score: 1}},
				Total: 1,
			}, nil
		}

		// First call fails on replica (57014) -> retries on primary, trips 30s cooldown, does NOT latch PGroonga.
		res, err := st.SearchLexicalPage(t.Context(), "site-a", catalog.LexicalSearchQuery{Query: "dragon", Sort: "newest", Limit: 10})
		if err != nil || len(res.Hits) != 1 || res.Hits[0].Item.ID != "from_primary" {
			t.Fatalf("first SearchLexicalPage = (%+v, %v)", res, err)
		}
		if st.pgroongaForcePrimary.Load() {
			t.Fatal("transient 57014 must NOT flip pgroongaForcePrimary")
		}
		if !st.replicaInCooldown() || readCalls.Load() != 1 || primaryCalls.Load() != 1 {
			t.Fatalf("unexpected counts after fallback: cooldown=%v read=%d primary=%d",
				st.replicaInCooldown(), readCalls.Load(), primaryCalls.Load())
		}

		// Second call within 30s goes straight to primary.
		res2, err := st.SearchLexicalPage(t.Context(), "site-a", catalog.LexicalSearchQuery{Query: "dragon", Sort: "newest", Limit: 10})
		if err != nil || res2.Hits[0].Item.ID != "from_primary" || readCalls.Load() != 1 || primaryCalls.Load() != 2 {
			t.Fatalf("cooldown call unexpected: res=%+v err=%v read=%d primary=%d", res2, err, readCalls.Load(), primaryCalls.Load())
		}

		// After 30s cooldown expires, SearchLexicalPage returns to replica.
		curTime = curTime.Add(31 * time.Second)
		res3, err := st.SearchLexicalPage(t.Context(), "site-a", catalog.LexicalSearchQuery{Query: "dragon", Sort: "newest", Limit: 10})
		if err != nil || res3.Hits[0].Item.ID != "from_replica" || readCalls.Load() != 2 || primaryCalls.Load() != 2 {
			t.Fatalf("post-cooldown call unexpected: res=%+v err=%v read=%d primary=%d", res3, err, readCalls.Load(), primaryCalls.Load())
		}
	})

	t.Run("PGroonga error permanently latches pgroongaForcePrimary without tripping replica cooldown", func(t *testing.T) {
		curTime := time.Date(2026, 12, 17, 13, 0, 0, 0, time.UTC)
		st := &Store{
			pool:        primary,
			readPool:    replica,
			schema:      `"crm"`,
			rawSchema:   "crm",
			items:       `"crm".catalog_items`,
			now:         func() time.Time { return curTime },
			capsChecked: true,
		}
		var readCalls, primaryCalls atomic.Int64
		st.searchLexicalPageOnPoolFn = func(_ context.Context, pool *pgxpool.Pool, _ string, _ catalog.LexicalSearchQuery, _ string, _ searchCapabilities) (catalog.LexicalSearchResult, error) {
			if pool == replica {
				readCalls.Add(1)
				return catalog.LexicalSearchResult{}, fmt.Errorf("catalog: lexical search: %w", &pgconn.PgError{
					Code:    "XX000",
					Message: "pgroonga: PGrnLookupWithSize: object isn't found: <Sources92859>",
				})
			}
			primaryCalls.Add(1)
			return catalog.LexicalSearchResult{
				Hits:  []catalog.LexicalSearchHit{{Item: catalog.Item{ID: "from_primary"}, Score: 1}},
				Total: 1,
			}, nil
		}

		res, err := st.SearchLexicalPage(t.Context(), "site-a", catalog.LexicalSearchQuery{Query: "dragon", Limit: 10})
		if err != nil || len(res.Hits) != 1 || res.Hits[0].Item.ID != "from_primary" {
			t.Fatalf("PGroonga fallback = (%+v, %v)", res, err)
		}
		if !st.pgroongaForcePrimary.Load() {
			t.Fatal("PGroonga error MUST set permanent pgroongaForcePrimary latch")
		}
		if st.replicaInCooldown() {
			t.Fatal("PGroonga error must NOT trip transient replica cooldown (non-PGroonga reads stay on replica)")
		}
		// Even 10 minutes later, lexical search stays permanently on primary.
		curTime = curTime.Add(10 * time.Minute)
		_, err = st.SearchLexicalPage(t.Context(), "site-a", catalog.LexicalSearchQuery{Query: "dragon", Limit: 10})
		if err != nil || readCalls.Load() != 1 || primaryCalls.Load() != 2 {
			t.Fatalf("latched PGroonga call unexpected: err=%v read=%d primary=%d", err, readCalls.Load(), primaryCalls.Load())
		}
	})
}

func TestBuildLexicalMatchCTEAndSortedPageSQL(t *testing.T) {
	st := &Store{
		schema:    `"crm"`,
		rawSchema: "crm",
		items:     `"crm".catalog_items`,
	}
	baseWhere, baseArgs, err := buildCatalogWhere("site-a", catalogWhereSpec{
		System:     "contentkit",
		ActiveOnly: true,
	})
	if err != nil {
		t.Fatalf("buildCatalogWhere: %v", err)
	}
	caps := searchCapabilities{
		pgroongaSchema:         `"public"`,
		pgroongaSearchTermsIdx: true,
		pgroongaBodyIdx:        true,
		pgroongaUseCondition:   true,
	}

	matchCTE, matchArgs := st.buildLexicalMatchCTE(baseWhere, "dragon", []string{"dragon"}, caps, true, baseArgs.values)
	// Unified match CTE MUST NOT truncate any route with per-route LIMIT.
	if strings.Contains(strings.ToUpper(matchCTE), "LIMIT") {
		t.Fatalf("unified match CTE must not contain per-route LIMIT: %s", matchCTE)
	}
	for _, wantFrag := range []string{
		"matched_keys AS (",
		"search_terms @> ARRAY[",
		"norm_title LIKE ",
		`OPERATOR("public".&@~)`,
		"search_weighted_tsv @@ to_tsquery('simple', ",
		"body_text LIKE ",
		" UNION ",
	} {
		if !strings.Contains(matchCTE, wantFrag) {
			t.Fatalf("matchCTE missing %q:\n%s", wantFrag, matchCTE)
		}
	}

	// Exact COUNT(*) SQL over unified match CTE.
	countSQL, countArgs := st.buildLexicalCountSQL(matchCTE, matchArgs)
	if !strings.HasPrefix(countSQL, "WITH matched_keys AS (") || !strings.HasSuffix(countSQL, "SELECT COUNT(*)::int FROM matched_keys") {
		t.Fatalf("unexpected countSQL:\n%s", countSQL)
	}
	if len(countArgs) != len(matchArgs) {
		t.Fatalf("countArgs len=%d, want %d", len(countArgs), len(matchArgs))
	}

	// Facet counts + total SQL over unified match CTE with minimal c. projection.
	facetSQL, facetArgs := st.buildLexicalFacetCountsAndTotalSQL(matchCTE, matchArgs, []string{"tags", "language", "rating"})
	for _, wantFrag := range []string{
		"base AS MATERIALIZED (",
		"SELECT c.language, c.tags, c.facets",
		`SELECT '__total__'::text AS facet_key`,
		`SELECT 'tags'::text AS facet_key`,
		`SELECT 'language'::text AS facet_key`,
	} {
		if !strings.Contains(facetSQL, wantFrag) {
			t.Fatalf("facetSQL missing %q:\n%s", wantFrag, facetSQL)
		}
	}
	if len(facetArgs) != len(matchArgs)+2 { // "rating" key + MaxFacetCountBuckets
		t.Fatalf("facetArgs len=%d, want %d", len(facetArgs), len(matchArgs)+2)
	}

	// SQL-pushed sorting + LIMIT + OFFSET past 1000 across every SQL-sortable mode.
	sortCases := []struct {
		name      string
		sortMode  string
		seed      string
		offset    int
		wantOrder string
		extraArgs int
	}{
		{
			name:      "newest past offset 1000",
			sortMode:  "newest",
			offset:    1500,
			wantOrder: "ORDER BY c.published_at DESC NULLS LAST, c.updated_at DESC, c.system ASC, c.kind ASC, c.id ASC",
			extraArgs: 2, // limit, offset
		},
		{
			name:      "oldest past offset 1000",
			sortMode:  "oldest",
			offset:    2400,
			wantOrder: "ORDER BY c.published_at ASC NULLS LAST, c.updated_at ASC, c.system ASC, c.kind ASC, c.id ASC",
			extraArgs: 2,
		},
		{
			name:      "title",
			sortMode:  "title",
			offset:    1200,
			wantOrder: "ORDER BY c.norm_title ASC, c.system ASC, c.kind ASC, c.id ASC",
			extraArgs: 2,
		},
		{
			name:      "numeric pages desc",
			sortMode:  "numeric:pages:desc",
			offset:    1056,
			wantOrder: "DESC NULLS LAST, c.published_at DESC NULLS LAST",
			extraArgs: 3, // key, limit, offset
		},
		{
			name:      "numeric pages asc",
			sortMode:  "numeric:pages:asc",
			offset:    1056,
			wantOrder: "ASC NULLS LAST, c.published_at DESC NULLS LAST",
			extraArgs: 3,
		},
		{
			name:      "seeded random",
			sortMode:  "random",
			seed:      "seed-42",
			offset:    1104,
			wantOrder: `|| ':' || c.system || ':' || c.kind || ':' || c.id) ASC`,
			extraArgs: 3, // seed, limit, offset
		},
		{
			name:      "unseeded random",
			sortMode:  "random",
			offset:    0,
			wantOrder: "ORDER BY random()",
			extraArgs: 2,
		},
	}
	for _, tc := range sortCases {
		t.Run(tc.name, func(t *testing.T) {
			pageSQL, pageArgs, err := st.buildLexicalSortedPageSQL(matchCTE, matchArgs, tc.sortMode, tc.seed, 24, tc.offset)
			if err != nil {
				t.Fatalf("buildLexicalSortedPageSQL(%s): %v", tc.sortMode, err)
			}
			if !strings.Contains(pageSQL, tc.wantOrder) {
				t.Fatalf("pageSQL missing %q:\n%s", tc.wantOrder, pageSQL)
			}
			if len(pageArgs) != len(matchArgs)+tc.extraArgs {
				t.Fatalf("pageArgs len=%d, want %d", len(pageArgs), len(matchArgs)+tc.extraArgs)
			}
			// Last two args must always be limit (24) and offset (tc.offset).
			gotLim := pageArgs[len(pageArgs)-2]
			gotOff := pageArgs[len(pageArgs)-1]
			if gotLim != 24 || gotOff != tc.offset {
				t.Fatalf("trailing (limit, offset) = (%v, %v), want (24, %d)", gotLim, gotOff, tc.offset)
			}
		})
	}
}

func TestValidateLexicalSearchQueryExtended(t *testing.T) {
	// Accepts Offset past 1000 up to MaxOffset, SQL sort modes, facets, and >500 ExcludeIDs.
	manyExcl := make([]string, 600)
	for i := range manyExcl {
		manyExcl[i] = fmt.Sprintf("id_%04d", i)
	}
	q, err := validateLexicalSearchQuery(catalog.LexicalSearchQuery{
		Query:           "dragon",
		Sort:            "numeric:pages:desc",
		RandomSeed:      "seed-1",
		Limit:           24,
		Offset:          catalog.MaxOffset,
		FacetsRequested: []string{"tags", "language"},
		ExcludeIDs:      manyExcl,
	})
	if err != nil {
		t.Fatalf("validateLexicalSearchQuery valid: %v", err)
	}
	if q.Offset != catalog.MaxOffset || q.Sort != "numeric:pages:desc" || len(q.ExcludeIDs) != 600 {
		t.Fatalf("unexpected validated query: offset=%d sort=%q excl=%d", q.Offset, q.Sort, len(q.ExcludeIDs))
	}

	// Rejects out-of-range offset, unsupported sort, bad random seed.
	for _, tc := range []struct {
		name string
		q    catalog.LexicalSearchQuery
	}{
		{name: "negative offset", q: catalog.LexicalSearchQuery{Query: "a", Offset: -1}},
		{name: "offset > MaxOffset", q: catalog.LexicalSearchQuery{Query: "a", Offset: catalog.MaxOffset + 1}},
		{name: "unsupported sort", q: catalog.LexicalSearchQuery{Query: "a", Sort: "popular_week"}},
		{name: "invalid numeric sort", q: catalog.LexicalSearchQuery{Query: "a", Sort: "numeric:BadKey:desc"}},
		{name: "random seed NUL", q: catalog.LexicalSearchQuery{Query: "a", RandomSeed: "abc\x00"}},
		{name: "too many exclude_ids", q: catalog.LexicalSearchQuery{Query: "a", ExcludeIDs: make([]string, catalog.MaxBrowseExcludeIDs+1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := validateLexicalSearchQuery(tc.q); !errors.Is(err, catalog.ErrInvalid) {
				t.Fatalf("expected ErrInvalid, got %v", err)
			}
		})
	}
}

func TestBuildListCatalogIDsSQL(t *testing.T) {
	st := &Store{
		schema: `"crm"`,
		items:  `"crm".catalog_items`,
	}

	// 1. Both System and ItemType specified -> primary-key SELECT id without DISTINCT.
	q1, err := catalog.ValidateListCatalogIDsQuery(catalog.ListCatalogIDsQuery{
		Scope:    "site-a",
		System:   "contentkit",
		ItemType: "gallery",
		AfterID:  "id_050",
		Limit:    100,
	})
	if err != nil {
		t.Fatalf("ValidateListCatalogIDsQuery q1: %v", err)
	}
	sql1, args1 := st.buildListCatalogIDsSQL(q1)
	wantSQL1 := `SELECT id FROM "crm".catalog_items WHERE scope = $1 AND system = $2 AND kind = $3 AND active = true AND id > $4 ORDER BY id ASC LIMIT $5`
	if sql1 != wantSQL1 {
		t.Fatalf("sql1 =\n%s\nwant:\n%s", sql1, wantSQL1)
	}
	if len(args1) != 5 || args1[0] != "site-a" || args1[1] != "contentkit" || args1[2] != "gallery" || args1[3] != "id_050" || args1[4] != 101 {
		t.Fatalf("args1 = %#v, want [site-a contentkit gallery id_050 101]", args1)
	}

	// 2. System omitted + IncludeUnpublished=true -> SELECT DISTINCT id, no active filter, default Limit=500 -> LIMIT 501.
	q2, err := catalog.ValidateListCatalogIDsQuery(catalog.ListCatalogIDsQuery{
		Scope:              "site-a",
		ItemType:           "gallery",
		IncludeUnpublished: true,
	})
	if err != nil {
		t.Fatalf("ValidateListCatalogIDsQuery q2: %v", err)
	}
	sql2, args2 := st.buildListCatalogIDsSQL(q2)
	wantSQL2 := `SELECT DISTINCT id FROM "crm".catalog_items WHERE scope = $1 AND kind = $2 ORDER BY id ASC LIMIT $3`
	if sql2 != wantSQL2 {
		t.Fatalf("sql2 =\n%s\nwant:\n%s", sql2, wantSQL2)
	}
	if len(args2) != 3 || args2[0] != "site-a" || args2[1] != "gallery" || args2[2] != catalog.DefaultListCatalogIDsLimit+1 {
		t.Fatalf("args2 = %#v", args2)
	}
}
