# User Intelligence Discovery Integration Guide

This guide describes the end-to-end contract for integrating User Intelligence's discovery stack (search, personalized recommendations, and rankings) into a host application — either **embedded in-process** (`embedded.Engine`) or against the **standalone HTTP server** (`cmd/user-intelligence-server`).

---

## The 6-Step Integration Contract

### Step 1: Project Business Rules into Facets & Boolean `Filter`

Keep every authorization, safety, content-rating, geo, and subscription rule expressible as catalog facets rather than ad-hoc post-filtering in the browser:

- **String facets (`facets`)**: multi-valued lowercase enums such as `rating` (`all_ages`, `mature`, `r18`), `status`, `format`, `category`, `collection`.
- **Numeric facets (`numeric_facets`)**: finite numbers for range queries such as `pages`, `duration_sec`, `price_cents`, `release_year`.
- **First-class fields**: `language`, `tags`, `creators`, `access_tiers`, `blocked_countries`, `aliases` (localized titles / alternate names for multi-language search).
- **Boolean `catalog.Filter` AST**: supports `and`, `or`, `not`, `facet_eq`, `facet_in`, `num_range`, `kind_in`, `tag_in`, `creator_in` (bounded to depth 4, 32 predicates, 64 `*_in` values, 4 KiB JSON).

```go
// Example: allow all_ages items with >= 10 pages, excluding a blocked tag.
minPages := 10.0
policy := &catalog.Filter{
	And: []*catalog.Filter{
		{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
		{NumRange: &catalog.NumRange{Key: "pages", Min: &minPages}},
		{Not: &catalog.Filter{TagIn: []string{"nsfw"}}},
	},
}
```

### Step 2: Sync Catalog, Backfill, Unpublish/Delete, and Public `Card`

1. **Real-time writes**: Call `UpsertCatalogItems` whenever an item is created or updated. Populate `Card` with **only public, non-secret rendering metadata** (slug, title, thumbnail key, badge, counts) so discovery responses render directly without an extra hydration round-trip.
2. **Immediate lifecycle sync**:
   - Call `UnpublishCatalogItem` / `UnpublishCatalogItems` (`POST /v1/catalog/items/unpublish`) to set `active = false` immediately while preserving history.
   - Call `DeleteCatalogItem` / `DeleteCatalogItems` (`DELETE /v1/catalog/items`) for hard removals/takedowns.
3. **Periodic cursor backfill**: Run a scheduled reconciliation job that walks your authoritative catalog in batches (up to `catalog.MaxBatchSize` = 500 items per call) to heal missed events or schema changes.

```go
_, err := ui.UpsertCatalogItems(ctx, catalog.Item{
	System:        "contentkit",
	Type:          "gallery",
	ID:            item.ID,
	Title:         item.Title,
	Aliases:       item.AlternateTitles,
	Tags:          item.Tags,
	Creators:      item.Creators,
	Language:      item.Language,
	AccessTiers:   item.AccessTiers,
	Facets:        map[string][]string{"rating": {item.Rating}},
	NumericFacets: map[string]float64{"pages": float64(item.PageCount)},
	Card: map[string]any{
		"slug":  item.Slug,
		"title": item.Title,
		"thumb": item.PublicThumbPath,
		"pages": item.PageCount,
	},
	PublishedAt: &item.PublishedAt,
	Active:      item.Published,
})
```

### Step 3: Define & Stream Engagement Signals

Stream behavioral events using `@openrails/user-intelligence-ui/events` in the browser and/or `ui.RecordEvent(s)` on the server:

- **Consumption (`exclude_seen`)**: `content_viewed` (`open`) and `content_progress` (`progress`, with `active_ms`, `furthest`, `current`, `length`, `unit`).
- **Hide / Unhide (`exclude_hidden`)**: `content_hidden` (`hide`) with `value: 1` to hide and `value: 0` to unhide. Cross-day `hide(1) -> unhide(0)` is resolved chronologically so unhidden items reappear cleanly in both ClickHouse and Baseline modes.
- **Preference & attribution**: `content_favorited`, `content_reacted`, `content_completed`, plus `request_id` and `position` from discovery results for search/recommendation CTR measurement.

When ClickHouse (`activity/clickhouse`) is wired via `ActivityWriter`, high-volume content activity routes directly to ClickHouse (keeping PostgreSQL `behavior_events` lean for funnel/CRM events).

### Step 4: Mint Asymmetric Query Tokens (`discovery+jwt`) with `forced_filters`

Your host backend authenticates the viewer (session cookie / JWT), determines their server-side entitlements, and mints a short-lived **asymmetric JWS** query token (`typ: "discovery+jwt"`, `aud: "user-intelligence"`, `DefaultTTL` = 15m, `MaxTTL` = 24h) signed with `ML-DSA-65`, `EdDSA`, `ES256`, or `RS256` — **zero shared secrets**!

#### Primary Pattern: AuthKit `keys.Source` + JWKS (`ML-DSA-65` by default)

Hosts using AuthKit reuse their existing `keys.Source` directly via `adapters/authkit` (automatic rotation, zero extra secrets to distribute):

```go
import authkitadapter "github.com/open-rails/user-intelligence/adapters/authkit"

signer, err := authkitadapter.NewQueryTokenSigner("site-main", "https://auth.example.com", keySource)

// Inside your host's GET/POST /api/v1/discovery-token endpoint:
tok, err := signer.Sign(ctx, querytoken.Claims{
	UserID:           session.UserID,      // locked server-side
	AnonymousID:      session.AnonymousID, // locked server-side
	ForcedFilters:    policy,              // non-bypassable AND at top of query
	AllowedEndpoints: []string{querytoken.EndpointSearch, querytoken.EndpointRecommend, querytoken.EndpointRankings},
})
```

Mount discovery in **one line** on embedded hosts:

```go
verifier, err := authkitadapter.NewQueryTokenVerifier("site-main", "https://auth.example.com", keySource)
mux.Handle("/api/v1/intelligence/", http.StripPrefix("/api/v1/intelligence", engine.DiscoveryHandler(verifier)))
```

Or on standalone `user-intelligence-server`, configure `UI_QUERY_TOKEN_ISSUERS` pointing at your AuthKit / OIDC JWKS endpoint (fetched with SSRF guards, 5m TTL cache, and rate-limited `kid`-miss refresh):

```json
[
  {
    "scope": "site-main",
    "issuer": "https://auth.example.com",
    "jwks_uri": "https://auth.example.com/.well-known/jwks.json"
  }
]
```

> **Optional HMAC fallback (`uiqt_...`):** External hosts without an asymmetric JWKS issuer can still configure `querytoken.NewSigner` / `querytoken.NewVerifier` (or `UI_QUERY_TOKEN_KEYS` JSON/CSV) with per-scope HMAC-SHA256 secrets (>= 32 bytes). Both formats can be verified side by side via `querytoken.NewVerifierWithConfig`.

Security guarantees enforced server-side on every request:
- Query tokens are accepted **only** on `POST /v1/search`, `POST /v1/recommend`, and `POST /v1/rankings` — never on catalog write, profile, event, poll, inbox, or outreach endpoints.
- Explicit typing (`typ: "discovery+jwt"`) and audience pinning (`aud: "user-intelligence"`) ensure regular AuthKit session/access tokens (`typ: "at+jwt"` / `"JWT"`) are always rejected with `401`, even when signed by the same key.
- Issuers are bound strictly to `(scope, issuer)` pairs so an issuer registered for `scope-a` can never mint valid tokens for `scope-b`.
- `forced_filters` is composed via `catalog.ComposeForcedFilters(claims.ForcedFilters, req.Filter)` after validating the caller's filter against standard bounds, so a browser cannot clear, OR away, or bypass `forced_filters`.
- Body `user_id`/`anonymous_id` and `X-UI-User-Id`/`X-UI-Anonymous-Id` headers are locked to the token's claims (`403 forbidden` on mismatch) and unconditionally overwritten from claims before execution.

### Step 5: Call Discovery Directly from the Browser with Fallback

Use `@openrails/user-intelligence-ui/discovery` in the frontend. It decodes the non-secret `exp` claim, caches the token in memory, singleflights concurrent `getToken()` calls, proactively refreshes before expiry, and retries once on HTTP `401`:

```ts
import { createDiscoveryClient } from "@openrails/user-intelligence-ui/discovery"

interface GalleryCard {
  slug: string
  title: string
  thumb: string
  pages: number
}

const discovery = createDiscoveryClient({
  // Embedded mount: baseUrl "/api/v1/intelligence", pathPrefix ""
  // Standalone server: baseUrl "https://ui.example.com" (default pathPrefix "/v1")
  baseUrl: "/api/v1/intelligence",
  pathPrefix: "",
  expectedScope: "site-main",
  refreshBufferSeconds: 30,
  getToken: async () => {
    const res = await fetch("/api/v1/discovery-token", { credentials: "include" })
    const { token } = (await res.json()) as { token: string }
    return token
  },
})

// Call invalidateToken() on sign-in, sign-out, age-gate toggle, or subscription change.
const res = await discovery.search<GalleryCard>({
  query: "starlight",
  exclude_seen: true,
  exclude_hidden: true,
  filter: { tag_in: ["sci-fi"] },
  limit: 24,
})
```

Always pair browser calls with a graceful UI fallback (e.g., cached popular list or host SQL fallback) if the discovery endpoint returns `5xx` or a network error.

### Step 6: Wire `identify` and GDPR Erasure

- **Anonymous-to-user stitching**: Call `tracker.identify()` (or `ui.Identify(ctx, anonymousID, userID)`) immediately after sign-in/sign-up so anonymous views/hides fold into the signed-in account in both PostgreSQL and ClickHouse (`links`).
- **Atomic GDPR erasure**: On account deletion, call `ui.EraseUser(ctx, userID, ...)` (or `engine.EraseUserTx` inside your own deletion transaction). When `ActivityEraser` is configured, erasure is fail-closed across PostgreSQL and ClickHouse — erased subjects are immediately suppressed from `Outcomes`, `SubjectExclusions`, and daily rollups before asynchronous deletion completes.

---

## Day-2 Operational Practices

### 1. Zero-Downtime Key Rotation

- **Asymmetric JWS/JWKS (recommended):** Rotate keys directly in AuthKit's `keys.Source` (keep the retired public key in `VerifyKeys` for at least `MaxTTL` + `MaxClockSkew`). `AsymmetricSigner` reads `SigningKeys()[0]` dynamically on every `Sign` call, embedded verifiers read `PublicKeys` live, and standalone verifiers refresh remote JWKS automatically on TTL expiry or rate-limited `kid` miss — zero restarts or secret coordination required.
- **HMAC fallback (`uiqt_...`):** `querytoken.NewVerifier` accepts multiple `SigningKey` entries per scope and checks them in constant time:
  1. **Add** the new key alongside the old key in `UI_QUERY_TOKEN_KEYS` (or `NewVerifier(oldKey, newKey)`) on all verifier instances and deploy.
  2. **Switch** the host's `querytoken.Signer` to mint tokens with `newKey` and deploy.
  3. **Wait** at least `MaxTTL` (or your configured token TTL + `MaxClockSkew`), then **remove** `oldKey` from the verifier config.

Never reuse signing credentials across scopes; `Verifier` isolates issuers by `(scope, issuer)` and HMAC keys strictly by `claims.Scope`.

### 2. Cursor-Expired Backfill Recovery

Catalog list cursors (`catalog.List`) bind to `(scope, filter_fingerprint, published_at, updated_at, system, type, id)`. If a long-running reconciliation job fails with an invalid/expired cursor or changes its filter shape, reset `Cursor = ""` and restart from the beginning rather than skipping pages. Always upsert idempotently and reconcile deletions/unpublishes by comparing active IDs per batch.

### 3. ClickHouse Rollup & Fallback Monitoring

Monitor three signals in production:
- **`clickhouse.Job` daily rollups**: alert if `RebuildDay` fails or lags past `00:15 UTC` (`content_daily` / `audience_daily` staleness degrades popularity rankings).
- **SignalPlane health & Writer buffer**: alert on `SignalPlane.Ready()` failures or sustained `Writer.Buffered()` growth (buffer caps drop oldest rows during prolonged ClickHouse outages).
- **Result `model` field**: track the ratio of `clickhouse-*` vs `baseline-*` responses across `Rankings`, `Recommend`, and `Search`. A sudden spike in `baseline-*` models indicates ClickHouse outage, cold rollups, or `SubjectExclusions` timeouts (`max_execution_time = 5`).

### 4. Zero-Result Search Analytics

Record `search_performed` events (with `result_count` and normalized query) and periodically review `GET /v1/analytics/search/no-results` and `GET /v1/analytics/search/summary` (CTR, average click position, MRR). Feed top zero-result queries back into catalog `aliases` and `tags` to close vocabulary gaps (especially for CJK/romanized/slang titles).

### 5. Card Hygiene & Size Budgets

`catalog.Item.Card` is returned verbatim to browsers in discovery results and cached in memory:
- Keep cards strictly **public** — never store PII, private URLs, signed media tokens, internal notes, or entitlement secrets in `Card`.
- Enforce compact payloads (well below `catalog.MaxCardBytes` = 8 KiB; target < 512 bytes per item) so a 50-item rankings response stays under ~25 KiB uncompressed.
- Keep `forced_filters` concise (small predicate trees) so minted query tokens stay well under `querytoken.MaxTokenBytes` (16 KiB, sized for ML-DSA-87 signatures plus compact filters) and HTTP header size limits.
