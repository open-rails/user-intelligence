# User Intelligence

User Intelligence is the CRM, unified customer core, behavioral event plane, and proactive outreach engine for OpenRails sites: customer inbox, feedback, outbound outreach (In-App `inbox`, Email, SMS, and opt-in Discord DMs), customer profiles & segments, unified event stream, funnel evaluation, catalog rankings/recommendations/search, and polls. The core module is completely independent of the host's authentication system — the host proves who a customer is and gives this library a stable UUID.

## Packages

| Package | What it holds |
| --- | --- |
| `github.com/open-rails/user-intelligence` | Root migration facade: `Migrate`, `MigrateDB`, and `Validate` running all 8 PostgreSQL schema chains in one call. |
| `inbox` | Host HTTP handler for the customer inbox and feedback, producer admission, transactional/marketing notice dispatch (`Email`, `SMS`, `DiscordDM`), one-click unsubscribe, and email tracking routes. |
| `notify` / `notify/postgres` | Inbox types (`Item`, `Mutation`, `Producer`, `Directory`) and PostgreSQL store: notices and work items, read/dismiss/workflow state, merge, and erasure. |
| `feedback` / `feedback/postgres` | Free-text customer feedback answers to a prompt about an optional subject, cursor-paginated listing (`{items, next_cursor, has_more}`), merge, and erasure. |
| `outbox` | Durable multi-channel message queue (`Email`, `SMS`, opt-in `DiscordDM`), unified consent/suppression ledger (`suppressions`), mandatory proactive outreach guardrails (quiet hours, frequency caps, `abort_if_event`, Global Holdout lift), open/click tracking, operator analytics (`Summary`, `ListDeliveries`, `AnalyticsHandler`), and erasure. |
| `profiles` / `profiles/postgres` | Unified customer profiles: bounded non-PII JSONB traits, billing snapshot, IANA timezone, per-channel/per-topic opt-in consent, proactive eligibility checks, cursor-paginated segment queries (`QuerySegments`), atomic profile merge, and erasure tombstones fencing future writes. |
| `behavior` / `behavior/postgres` | Unified customer event plane (`behavior_events`) absorbing content interactions, buying-funnel steps, search queries, and commerce events; high-entropy `anonymous_id` hashing, PII-stripped properties, `idempotency_key` deduplication, search/click attribution (`request_id`, `position`, `result_count`), value/currency tracking, `POST /events` + `POST /identify` HTTP handler, user summaries, search analytics, retention pruning, and erasure. |
| `journey` / `journey/postgres` | Ordered multi-step funnel evaluation (`EvaluateFunnel`) over the unified `behavior_events` stream, objective drop-off classification, and erasure. |
| `polls` / `polls/postgres` | Single-select and multi-select polls (`max_choices >= 1`), optional subject attachment, authenticated or privacy-preserving anonymous voting (`X-Anonymous-Id` / `anonymous_id`), exact unique-voter shares, cursor pagination, merge, and erasure. |
| `catalog` / `catalog/postgres` | Lightweight content catalog metadata (`Item`, `DeleteRef`, `Store`) synced by host apps for popularity rankings, personalized recommendations, and search (GIN indexes on `tags`, `creators`, `access_tiers`, `blocked_countries`, and `search_tsv`). Pure-Go domain package with zero PostgreSQL imports. |
| `activity` | Pure-Go content activity log domain (`Row`, `Outcome`, `Thresholds`, `OutcomeValue`, `Store`, `Writer`, `Eraser`), browser-direct event bridge (`WithActivityWriter`), and debounced signed-in `ReadingStateExtractor` / `ReadingStateSink` ETL. Zero database driver dependencies. |
| `activity/clickhouse` | Separate Go submodule (`github.com/open-rails/user-intelligence/activity/clickhouse`) implementing the ClickHouse activity log, daily rollups (`content_daily`, `audience_daily`), outcome scoring, multi-window popularity (with `gated_days` denominator boost), affinity recommender & personalized search (`Recommender`), background rollup/erasure `Job`, and `SignalPlane` reconnect supervisor without adding ClickHouse drivers to the root module. |
| `recommend` | Pluggable intelligence read contracts (`Ranker`, `Recommender`, `Searcher`, `Engine`) and deterministic `Baseline` implementation over `catalog.Store` + `behavior.Store` (age-decayed popularity rankings, tag/creator affinity recommendations with `ExcludeSeen`/`ExcludeIDs` and cold-start fallback, and affinity-boosted search with Algolia-style facets). Pure Go, zero PostgreSQL imports. |
| `embedded` | In-process User Intelligence engine (`embedded.New`, `embedded.NewWithStores`, `Engine.Scope(scope) *client.Client`, `Start`/`Close`, `EraseUserTx`) mirroring OpenRails' embedded architecture: zero HTTP, zero JSON, zero network hops. |
| `server` / `cmd/user-intelligence-server` | Standalone external HTTP service with scope-bound API key auth (`service`, `ingest`, `admin`), `X-UI-Expected-Scope` / `X-UI-Bound-Scope` scope-binding guard, `/livez` + `/readyz` probes, Standard Webhooks receivers (`/v1/webhooks/{openrails,authkit}`), atomic cross-subsystem GDPR erasure & profile merge, and REST endpoints for every subsystem. |
| `client` | Unified, zero-PostgreSQL Go SDK (`github.com/open-rails/user-intelligence/client`): one `*client.Client` handle works identically against an in-process `embedded.Engine` (`NewWithBackend` / `Engine.Scope`) or a remote standalone/SaaS HTTP server (`New` with scope-binding verification, typed `*APIError`, and no-redirect HTTP transport). |
| `ingest/openrails` | Zero-PostgreSQL OpenRails commerce & billing event ingester (`MapEvent`, `IngestEvent`, Standard Webhooks `NewWebhookHandler`) recording `commerce.*` events (with revenue value/currency) and profile billing snapshots into any `*client.Client`. |
| `ingest/contentkit` | Zero-PostgreSQL ContentKit catalog event syncer (`HTTPEventSource`, `CatalogSyncer` with per-item coalescing and `ErrCursorExpired` resync) and app-side pull-through `LazyRankingsCache` (TTL, singleflight deduplication, stale fallback, `SnapshotWriter`). |
| `webhook` | Stdlib-only, zero-PostgreSQL HMAC-SHA256 signed outbound webhook dispatcher and verifier (`X-UI-Timestamp`, `X-UI-Signature: v1=...`, replay protection, SSRF-safe dialer, no redirects). |
| `adapters/authkit` | Separate Go module (`github.com/open-rails/user-intelligence/adapters/authkit`) wiring AuthKit identity, directory lookups, and `Deps.OnPurge` erasure to User Intelligence without coupling the core module to AuthKit. |
| `sdk/ui` | `@openrails/user-intelligence-ui`: unified browser event tracker (`/events`), inbox/feedback/polls/analytics clients, React hooks (`useEventTracker`, `useNotificationInbox`, `useNotificationUnread`, `useEmailAnalytics`), and themeable components. |

## Unified Client Architecture & Deployment Modes

Mirroring OpenRails' unified client design, host application servers program against a single `*client.Client` handle (`github.com/open-rails/user-intelligence/client`) regardless of whether User Intelligence runs **in-process** or as a **remote standalone/SaaS server**. An embedded-vs-remote parity suite (`embedded/parity_test.go`, `embedded/postgres_test.go`) verifies identical behavior across both modes.

### Server-Side Read & Hydration Flow

The primary read/hydration path is **`frontend → app-server → user-intelligence`** (never browser-direct ID hydration):

1. The host application server syncs lightweight content metadata via `UpsertCatalogItems` / `DeleteCatalogItems` (IDs, titles, tags, creators, language, active flag — no media URLs or paywall rules).
2. `Rankings`, `Recommend`, and `Search` are strictly **server-to-server** (`RoleService` / `RoleAdmin` in standalone mode; `RoleIngest` is rejected with `403 Forbidden`) or **in-process** via `embedded.Engine.Scope(scope)`. On page/feed requests, the host app server receives ranked content IDs + scores + reasons + a UUIDv7 `RequestID` (for click/purchase attribution), caches ranked IDs if desired, applies site business rules (paywalls, entitlements, geo/NSFW/visibility filters), and hydrates media URLs from its own DB/CDN in a **single browser round-trip**.
3. `RoleIngest` is dedicated to browser/edge telemetry writes (`POST /v1/events`, `POST /v1/identify`), deliverability ingestion (`POST /v1/deliverability/events`), and customer-facing poll reads/votes (`GET /v1/polls`, `GET /v1/polls/{id}`, `POST /v1/polls/{id}/vote`).

### 1. Embedded In-Process Engine (Zero Network Hops)

Hosts running User Intelligence inside the same process against a host-owned PostgreSQL pool construct one `*embedded.Engine` and hand each site/tenant a cheap, concurrency-safe `*client.Client` via `Engine.Scope(scope)` — zero HTTP, zero JSON serialization, zero network hops:

```go
eng, err := embedded.New(ctx, embedded.Config{
	Schema: "crm", // runs all 8 migration chains (or set SkipMigrations: true for read-only Validate)
}, embedded.Deps{Postgres: pool})
if err != nil {
	return err
}
_ = eng.Start(ctx) // runs background event retention pruners
defer eng.Close(context.Background())

ui := eng.Scope("site-main") // *client.Client — identical API to client.New(...)
if _, err := ui.UpsertCatalogItems(ctx, catalog.Item{
	System: "contentkit", Kind: "gallery", ID: "gal_123",
	Title: "Starlight Anthology", Tags: []string{"sci-fi"}, Creators: []string{"studio-nova"}, Active: true,
}); err != nil {
	return err
}
recs, err := ui.Recommend(ctx, recommend.RecommendQuery{
	UserID: userID, System: "contentkit", Kind: "gallery", ExcludeSeen: true, Limit: 24,
})
```

### 2. Standalone / Hosted Intelligence Server (Multi-Service & SaaS)

Swap only the constructor — all host call sites keep the exact same `*client.Client` methods:

```bash
DATABASE_URL="postgres://user:pass@localhost:5432/userintel?sslmode=disable" \
UI_SCHEMA="crm" \
UI_LISTEN_ADDR=":8090" \
UI_AUTO_MIGRATE="true" \
UI_API_KEYS='[{"scope":"site-main","role":"service","secret":"ui_svc_..."},{"scope":"site-main","role":"ingest","secret":"ui_ing_..."},{"scope":"site-main","role":"admin","secret":"ui_adm_..."}]' \
go run ./cmd/user-intelligence-server
```

`UI_API_KEYS` accepts either a JSON array of `server.APIKey` objects (`secret` or pre-hashed `secret_hash`) or comma-separated `scope:role:secret` entries.

Every authenticated request verifies its bearer API key with constant-time SHA-256 comparison, checks `X-UI-Expected-Scope` against the key's bound scope (`403 scope_mismatch` before executing any handler), and echoes `X-UI-Bound-Scope: <scope>` on responses.

```go
uiClient, err := client.New(client.Config{
	BaseURL:       "https://intelligence.example.com",
	APIKey:        os.Getenv("UI_SERVICE_KEY"),
	ExpectedScope: "site-main",
})
_, err = uiClient.UpsertProfile(ctx, client.ProfileUpsert{
	UserID:   userID,
	Timezone: "America/New_York",
	Traits:   map[string]any{"tier": "pro"},
	Billing:  &profiles.Billing{Status: "active", PlanKey: "pro_monthly", Active: true},
	Consent:  &profiles.Consent{EmailMarketing: true, ProactiveOutreach: true},
})
// Atomic cross-subsystem GDPR erasure in one PostgreSQL transaction:
err = uiClient.EraseUser(ctx, userID, client.WithEraseEmail(email))
```

Signed outbound webhooks to host backends use HMAC-SHA256 over `"<unix-timestamp>.<bodyBytes>"` (`X-UI-Timestamp`, `X-UI-Signature: v1=<hex>`, `X-UI-Event`, `X-UI-Delivery-Id`, `X-UI-Scope`):

```go
if err := webhook.Verify(endpointSecret, r.Header, rawBody, webhook.DefaultMaxSkew); err != nil {
	http.Error(w, "invalid signature", http.StatusUnauthorized)
	return
}
```

### Standalone HTTP API Reference (`v0.9.0`)

#### Wire Conventions

- **Uniform Cursor Pagination:** Every paginated list endpoint returns `{"items": [...], "next_cursor": "...", "has_more": true|false}`. `items` is always a JSON array (never `null`), and `has_more` is `true` iff `next_cursor` is non-empty. Keyset cursors bind to scope and filter fingerprints.
- **Uniform Batch Partial-Failure Reporting:** Batch write endpoints (`POST /v1/events`, `POST /v1/catalog/items`, `DELETE /v1/catalog/items`) return `{"accepted": N, "rejected": [{"index": i, "code": "...", "message": "..."}]}` (`POST /v1/events` also includes `"events": [...]`). If some items succeed and others fail validation, the valid items are persisted and returned with `202 Accepted` / `200 OK`; if **all** items in a batch are invalid, the server returns `400 Bad Request` with `{"error": {...}, "accepted": 0, "rejected": [...]}`.
- **Structured Errors:** Non-2xx responses use `{"error": {"code": "...", "message": "..."}}`.
- **Identity Headers:** Scope-bound keys may carry `X-UI-Expected-Scope` (verified against the key's bound scope), `X-UI-User-Id` (for user-scoped service calls), and `X-UI-Anonymous-Id` / `X-Anonymous-Id` (for anonymous events and poll voting).

#### Complete Route Table

| Route | Roles | Purpose |
| --- | --- | --- |
| `GET /livez` | public | Liveness probe (`{"status":"ok"}`). |
| `GET /readyz` | public | Readiness probe (pings PostgreSQL pool when configured). |
| `PUT /v1/profiles/{user_id}` | `service`, `admin` | Upsert profile traits, billing snapshot, consent flags, and/or IANA `timezone`. |
| `GET /v1/profiles/{user_id}` | `service`, `admin` | Fetch unified customer profile. |
| `DELETE /v1/profiles/{user_id}` | `service`, `admin` | Atomic cross-subsystem GDPR erasure (`204 No Content`; optional `email`, `phone`, `discord_user_id` via query or JSON body). |
| `GET /v1/profiles/{user_id}/summary` | `service`, `admin` | Behavioral summary (`event_counts`, `recent_subjects`, `last_occurred_at`). |
| `POST /v1/profiles/merge` | `service`, `admin` | Atomically merge `source_user_id` into `target_user_id` across profiles, events, outbox, inbox, feedback, and polls. |
| `POST /v1/events` | `service`, `ingest` | Ingest a single event or batch `{"events": [...]}` (`202 Accepted`, `{accepted, rejected, events}`). Accepts `event`, `anonymous_id`, `item_id` or `subject`, `request_id`, `position`, `result_count`, `value`, `value_currency`, `idempotency_key`, funnel/UTM fields, and `properties`. |
| `GET /v1/events` | `service`, `admin` | Cursor-paginated event log (`{items, next_cursor, has_more}`; filterable by `user_id`, `event`, `item_id` or `subject_*`, `surface`, `since`, `before`). |
| `POST /v1/identify` | `service`, `ingest` | Stitch `anonymous_id` to `user_id` with first-link-wins 30-day backfill (`{"backfilled": N}`). |
| `POST /v1/funnels/evaluate` | `service`, `admin` | Evaluate ordered multi-step funnels over `behavior_events` with per-step conversion counts and drop-off analysis. |
| `POST /v1/catalog/items` | `service`, `admin` | Batch upsert catalog metadata (`{accepted, rejected}`). |
| `DELETE /v1/catalog/items` | `service`, `admin` | Batch delete catalog items (`{accepted, rejected}`). |
| `POST /v1/rankings` | `service`, `admin` | Server-to-server age-decayed popularity rankings (returns `request_id` for attribution). |
| `POST /v1/recommend` | `service`, `admin` | Server-to-server personalized recommendations (`exclude_seen`, `exclude_ids`, cold-start fallback). |
| `POST /v1/search` | `service`, `admin` | Server-to-server full-text + affinity-boosted catalog search. |
| `GET /v1/analytics/search/no-results` | `service`, `admin` | Top zero-result search queries for catalog gap detection. |
| `GET /v1/analytics/search/summary` | `service`, `admin` | Search volume, zero-result rate, and click-through summary. |
| `GET /v1/inbox/me/notifications` | `service` + `X-UI-User-Id` | Signed-in user's inbox page (`{items, next_cursor, has_more}`). |
| `GET /v1/inbox/me/notifications/{id}` | `service` + `X-UI-User-Id` | Single notification. |
| `PUT` / `DELETE /v1/inbox/me/notifications/{id}/read` | `service` + `X-UI-User-Id` | Mark notification read or unread. |
| `PUT` / `DELETE /v1/inbox/me/notifications/{id}/dismiss` | `service` + `X-UI-User-Id` | Archive or restore notification. |
| `POST /v1/inbox/me/feedback` | `service` + `X-UI-User-Id` | Submit user feedback answer via inbox handler. |
| `GET /v1/outreach/summary` | `service`, `admin` | Delivery, engagement, last-touch revenue attribution, and Global Holdout incremental lift summary. |
| `GET /v1/outreach/deliveries` | `service`, `admin` | Cursor-paginated outreach delivery history (`{items, next_cursor, has_more}`). |
| `POST /v1/outreach/dispatch` | `service`, `admin` | Guardrail-enforced outreach dispatch across `inbox`, `email`, `sms`, or `discord_dm` (supports `once_per_category`, `thread_id`, `in_reply_to`, `author_kind`, and `author_id`). |
| `GET /v1/outreach/context/{user_id}` | `service`, `admin` | Zero-PII AI/outreach context bundle (profile, per-channel eligibility, behavior summary, recent events, recent delivery summaries, recommendations). |
| `POST /v1/outbox/categories/check` | `service`, `admin` | Batch check which `user_ids` (up to 1,000) already have an active or sent delivery for a `category`. |
| `POST /v1/outbox/inbound` | `service`, `admin` | Record an inbound customer email (`external_id` idempotent), matched to its thread by signed `Reply-To` address, explicit `thread_id`/`user_id`, or `In-Reply-To`/`References`. The request body limit is 1 MiB (413): drop attachments first. |
| `GET /v1/outbox/users/{user_id}/history` | `service`, `admin` | Cursor-paginated unified outbound + inbound communication log for a user (`order=desc\|asc`, `thread_id`, `category`, `channel`, `direction`; redacts `sensitive` rows). |
| `GET /v1/outbox/threads/{thread_id}` | `service`, `admin` | Cursor-paginated bidirectional message chain of one email thread (`limit`, `cursor`, `order=asc\|desc`; redacts `sensitive` rows). |
| `POST /v1/segments/query` | `service`, `admin` | Cursor-paginated audience segment cohort query (`{items, next_cursor, has_more}`). |
| `POST /v1/deliverability/events` | `service`, `ingest`, `admin` | Ingest `hard_bounce`, `soft_bounce`, `spam_complaint`, `sms_stop`, `sms_start`, `unsubscribe`, `discord_dm_closed` events. |
| `GET /v1/suppressions` | `service`, `admin` | List channel suppressions (`channel`, `user_id`, `reason`, `include_lifted`, `limit`). |
| `POST /v1/suppressions/lift` | `service`, `admin` | Lift an active suppression for a user or channel destination. |
| `GET /v1/polls` | `service`, `ingest`, `admin` | Cursor-paginated poll list (`{items, next_cursor, has_more}`). |
| `POST /v1/polls` | `admin`, `service` | Create a poll question. |
| `GET /v1/polls/{id}` | `service`, `ingest`, `admin` | Load a poll question with vote counts and `viewer_choices`. |
| `POST /v1/polls/{id}/vote` | `service`, `ingest` | Submit single- or multi-select vote (authenticated or `anonymous_id`). |
| `POST /v1/polls/{id}/close` | `admin`, `service` | Close a poll question. |
| `POST /v1/feedback` | `service` | Record a customer feedback answer. |
| `GET /v1/feedback` | `service`, `admin` | Cursor-paginated feedback answers (`{items, next_cursor, has_more}`). |
| `POST /v1/webhooks/openrails` | Standard Webhooks HMAC | Ingest OpenRails commerce/billing webhooks bound cryptographically to a fixed scope. |
| `POST /v1/webhooks/authkit` | Standard Webhooks HMAC | Ingest AuthKit account webhooks (non-PII trait sync + atomic GDPR erasure on `user.purged`). |

### Direct Package Wiring (Custom Embedded Hosts)

Hosts that only want individual subsystems or custom HTTP handlers can apply all eight schema chains with `userintelligence.Migrate(ctx, pool, "crm")` and mount `inbox.Inbox.Handler`, `behavior.Handler`, `polls.Handler`, `polls.AdminHandler`, `journey.AdminHandler`, and `outbox.Outbox.AnalyticsHandler` directly on their own router.

## Supported Outreach Channels, Consent Ledger & Mandatory Guardrails

### Supported Channels (No Web Push)

User Intelligence supports **four outreach channels**:
1. **In-App Inbox (`inbox`)** — persistent notices and work items served to the signed-in user via `inbox.Handler` / `@openrails/user-intelligence-ui`.
2. **Email (`email`)** — transactional, marketing, and proactive outreach via `helpers/message/email` (SMTP/provider transport), with RFC 8058 one-click unsubscribe and optional HMAC-signed open/click tracking.
3. **SMS (`sms`)** — strictly opt-in (off by default unless a rule enables `SMS: true`), E.164 validated, bounded by `SMSMaxLength`, via `helpers/message/twilio` or any custom `outbox.SMSSender`.
4. **Opt-In Discord DMs (`discord_dm`)** — opt-in direct messages for users who share a server with the site's Discord bot (`profiles.Consent.DiscordDM` + `outbox.DiscordSender` / `outbox.NewDiscordWebhookSender`), automatically suppressed on `discord_dm_closed` (HTTP 403 / code `50007`).

**Web Push notifications are intentionally not supported.**

### Unified Consent & Suppression Ledger

Every outbound delivery (`email`, `sms`, `discord_dm`) checks both the customer's profile consent and the hashed `suppressions` ledger before queuing or sending:
- Provider/carrier events ingested via `POST /v1/deliverability/events` (`hard_bounce`, `spam_complaint`, `sms_stop`, `unsubscribe`, `discord_dm_closed`) atomically record a scoped SHA-256 destination hash in `suppressions`, revoke channel consent on `profiles` (and `notify_recipients` for email), and cancel queued marketing/outreach sends.
- `sms_start` (or operator `POST /v1/suppressions/lift`) lifts the corresponding suppression cleanly.
- Account erasure (`EraseUserTx` / `EraseAddressTx`) removes all outbox rows and hashed suppression entries for that user/destination atomically.

### Mandatory Proactive Outreach Guardrails

`POST /v1/outreach/dispatch` (and `Outbox.Dispatch`) enforces every guardrail atomically before queuing or sending proactive/marketing outreach:
- **Quiet Hours (`quiet_hours`)**: Evaluates the user's IANA `profile.timezone` (falling back to `default_timezone`) and either defers (`scheduled_for` next allowed window) or suppresses sends during local quiet hours.
- **Frequency Caps (`channel_caps`, `global_cap`, `proactive_cooldown`, `max_proactive_30d`)**: Prevents over-messaging across channels and rolling windows.
- **Mid-Flight Event Abort (`abort_if_event`)**: Checks `behavior_events` both at dispatch time and immediately before the outbox worker sends a deferred message — if the customer already converted or performed a qualifying event (e.g. `checkout_paid`), the send is aborted cleanly (`status = "aborted"`).
- **Global Holdout Incremental Lift (`holdout`)**: Deterministically assigns a configured percentage (`percent`) of eligible users per `experiment_key` to a silent control cohort (`status = "suppressed_holdout"`). `GET /v1/outreach/summary` compares treatment vs holdout conversions and revenue to report `holdout_users`, `holdout_converted`, `holdout_conversion_rate`, `holdout_revenue`, `incremental_conversion_lift`, and `incremental_revenue_per_user`.
- **Zero-PII AI Context (`GET /v1/outreach/context/{user_id}`)**: Gives LLM/automation workers everything needed to personalize outreach (traits, billing state, per-channel eligibility, recent behavior, recent delivery outcomes, and ranked recommendations) with **zero email addresses, phone numbers, or raw message content**.

### Per-User Communication Log, Category Deduplication & Bidirectional Email Threads

For incident notices, billing communications, and human/LLM-authored customer email chains, `outbox` provides permanent retention, once-per-category deduplication, and vendor-neutral bidirectional email threads:

- **Flexible Categories & Permanent Retention:** Category identifiers accept lowercase hyphenated and dotted slugs (for example `security-notice-2026-01`, `billing-migration-2026`, or `openrails.receipt`, up to 128 bytes). `message.Message` allows no hyphen in a category, so a `message.Sender` gets underscores in their place; records and `SMSSender`/`DiscordDMSender` transports keep the slug. Set `RetainForever: true` on `outbox.Config` or `inbox.DirectEmailConfig` to disable the 90-day age pruner (for both outbound deliveries and inbound replies) while keeping GDPR `EraseUser` / `EraseUserTx` deletion atomic across `outbox`, `suppressions`, and `outbox_inbound_messages`.
- **Once-Per-Category Deduplication & Batch Checks:** Set `OncePerCategory: true` on `DispatchRequest` to atomically suppress duplicate sends (`decision: "suppressed"`, `reason: "already_notified_category"`) whenever `(scope, user_id, category)` already has an active or sent row (`queued`, `sending`, `sent`, `held`), under a transaction-scoped PostgreSQL advisory lock across transactional and outreach sends. A retry after a `failed`, `aborted`, `suppressed`, or `discarded` outcome is sent, also under the same `id`; without `OncePerCategory`, repeating such an `id` sends nothing and answers with that outcome (`failed` and its reason). The outbox is the ledger, so deduplication lasts only as long as `Retain`: set `RetainForever` where once must mean ever. `CheckNotifiedCategory` (`POST /v1/outbox/categories/check`) checks up to 1,000 users in one read query.
- **Signed `Reply-To` Addresses:** Configure `ReplyToSecret` and `ReplyToDomain` (optionally `ReplyToPreviousSecrets`, `ReplyToLocalPartPrefix`, `ReplyToName`), or call `outbox.MintReplyToAddress` / `outbox.VerifyReplyToToken`, to send mail with an RFC 5321-safe, case-insensitive, zero-PII HMAC-SHA256 `Reply-To` address (`reply+<53-char-base32>@<domain>`) bound to `(scope, thread_id)`. Outbound mail records no `Message-ID`, since its transport chooses one, so the signed address is what ties a reply to it.
- **Inbound Replies:** Webhook handlers for any inbound mail provider (SendGrid Inbound Parse, Cloudflare Email Routing, Postmark, SES) pass the raw mail to `RecordInboundMessage` (`POST /v1/outbox/inbound`), which deduplicates on `external_id` and never refuses mail for its content: it cleans and truncates headers to 998 bytes and each body to 256 KiB. The strongest claim picks the thread, recorded as `matched_by`: a signed address in `to_address` (`token`), the caller's `thread_id`/`user_id` (`explicit`), then `In-Reply-To`/`References` naming an earlier inbound message (`header`, the sender's unproven claim, never followed against the caller's); `match_conflict` marks claims that disagreed. A thread belongs to one user: dispatching to another user in it is refused, and mail in it that named nobody becomes its user's. A signed address whose thread was erased or expired (`stale_token`) starts a new thread of no user.
- **Unified History & Threads:** `ListUserHistory` (`GET /v1/outbox/users/{user_id}/history`) and `GetThread` (`GET /v1/outbox/threads/{thread_id}`) return pages of merged outbound + inbound email with `author_kind` (`system`, `human`, `llm`), `author_id`, subjects, and bodies while redacting `sensitive = true` rows and keeping `GET /v1/outreach/context/{user_id}` strictly zero-PII. Inbound text is untrusted: sanitize `body_html` before rendering it.

## Automatic Ingestion & Lazy Rankings Cache

- **OpenRails commerce ingestion (`ingest/openrails`)**: Call `openrails.IngestEvent(ctx, uiClient, evt)` in-process or mount `openrails.NewWebhookHandler(...)` to map checkout, subscription, payment failure, and refund events into `commerce.*` events (including `value` and `value_currency` for revenue attribution) and `profiles.Billing` snapshots.
- **AuthKit profile & erasure sync (`adapters/authkit`)**: Tail AuthKit's event stream with `authkit.NewAccountEventTailer(...)` (or wire `authkit.AccountEventHandler` / `authkit.NewWebhookHandler`) to sync strictly non-PII account traits (`locale`, `username`, `email_verified`, `phone_verified`, `account_status` — never raw email/phone) and trigger atomic GDPR erasure on `user.purged`.
- **ContentKit catalog sync & lazy rankings cache (`ingest/contentkit`)**:
  - `contentkit.CatalogSyncer` polls ContentKit's `GET /v1/events`, coalesces create/update/restore vs unpublish/delete/purge per `(kind, content_id)`, hydrates lightweight metadata via `ItemHydrator`, writes to `*client.Client`, advances the cursor only after sink writes succeed, and recovers cleanly via `OnCursorExpired` on HTTP `410` / `event_cursor_expired`.
  - `contentkit.LazyRankingsCache` implements the app-side pull-through cache (`frontend → app-server → user-intelligence`): per-key TTL (default `5m`), singleflight deduplication on concurrent misses, optional `MaxStale` fallback, and lazy `SnapshotWriter` / `OnRefresh` callbacks.
- **Standalone server webhook receivers (`server`)**: Configure `OpenRailsWebhooks` and/or `AuthKitWebhooks` on `server.Config` (or `server.PostgresConfig`) to expose `POST /v1/webhooks/openrails` and `POST /v1/webhooks/authkit`. Each `whsec_` signing secret binds cryptographically to a fixed tenant `Scope` (supporting multiple secrets per scope for zero-downtime rotation).

## ClickHouse Activity Plane & Reading-State ETL (`activity` / `activity/clickhouse`)

High-volume content activity (`open`, `progress`, `reaction`, `favorite`, `hide`, `search`) can bypass PostgreSQL `behavior_events` and stream directly into ClickHouse while keeping the root `user-intelligence` module free of ClickHouse driver dependencies:

- **Pure-Go activity domain & ETL (`activity`)**: Defines `Row`, `Thresholds`, `outcomevalue.Table` (`Q`, `Defaults`, `Of`), storage contracts (`Store`, `Writer`, `Eraser`), browser-to-activity bridge (`FromBehaviorEvent`, `WithActivityWriter`), and `ReadingStateExtractor` — a non-blocking debouncer that collapses high-frequency signed-in progress ticks (default `2s` flush; immediate async wake on `open`/`hide`) into compact `ReadingStateDelta` batches pushed to a host-supplied `ReadingStateSink` (e.g., ContentKit PostgreSQL `reading_state`).
- **ClickHouse submodule (`activity/clickhouse`)**: Separate Go module (`github.com/open-rails/user-intelligence/activity/clickhouse`) providing:
  - **Schema & migrations (`Migrate`, `MigrateStandalone`, `CheckSchema`)**: Four-table DDL (`activity` with 90-day partition TTL, `content_daily`, `audience_daily`, `erasures` `ReplacingMergeTree(erased_at)`), supporting both replicated cluster mode (`ReplicatedMergeTree` + `ON CLUSTER` via `migratekit/chmigrate`) and single-node non-replicated mode (`MergeTree()` / `ReplacingMergeTree(erased_at)`).
  - **Outage-resilient intake (`Writer`, `SignalPlane`)**: Multi-scope async batcher (`FlushEvery = 1s`, `MaxBuffered = 50_000` drop-oldest cap, `async_insert = 1`) backed by a lock-free `SignalPlane` reconnect supervisor (`Ping` + `CheckSchema`, exponential backoff `1s..1m`) so ClickHouse outages never stall host requests.
  - **Outcomes, rollups, popularity & affinity (`Store`, `Job`, `Recommender`)**: Pace-guarded `Outcomes` (`bounce`/`neutral`/`good`/`complete` + last reaction/reason + anonymous→account `ui_links` folding), generation-swapped `RebuildDay` rollups, single-query multi-window `Popularity` (with `ui_gated_days` `audience_daily` denominator scaling and `LiveDays` trending normalization), background rollup/erasure `Job` (`RollupEvery = 1h`, `CloseDelay = 15m` post-midnight UTC, `EraseEvery = 24h`), and a ClickHouse-backed `recommend.Engine` (`Rankings`, `Recommend`, `Search`) with Algolia-style facets (`language`, `allowed_access_tiers`, `country`, `tags`, `creators`, `exclude_ids`) and transparent `Baseline` fallback.
  - **CI verification**: The `activity-clickhouse` GitHub Actions job runs the submodule's full unit and integration suite against PostgreSQL 18 and ClickHouse 25.8 (Keeper + TLS + single-node standalone + end-to-end GDPR erasure). Set `USER_INTELLIGENCE_CH_ADDR` (and optionally `USER_INTELLIGENCE_TEST_URL`, `USER_INTELLIGENCE_CH_TLS_ADDR`, `USER_INTELLIGENCE_CH_CA_FILE`) to execute integration tests locally.

## Mounting the Inbox (Embedded Host Routes)

`inbox.New` takes the schema `notify/postgres` and `feedback/postgres` migrated, this deployment's app, and every producer the host admits. `Handler` serves the customer routes relative to where the host mounts it:

| Route | Purpose |
| --- | --- |
| `GET /me/notifications?limit=&cursor=&unread=&dismissed=` | The signed-in user's page, newest first: `{items, next_cursor, has_more}`. |
| `GET /me/notifications/{id}` | One notification. |
| `PUT` / `DELETE /me/notifications/{id}/read` | Mark read or unread. |
| `PUT` / `DELETE /me/notifications/{id}/dismiss` | Archive or restore. |
| `POST /me/feedback` | The signed-in user's answer, `{prompt, subject, text}`: `201` with `{id, prompt, subject, text, created_at}`. |
| `POST /notifications/{producer}` | A remote producer's batch, `{"mutations": [...]}`, signed with its Standard Webhooks secret. |
| `GET` / `POST /unsubscribe/{token}` | Marketing email RFC 8058 one-click unsubscribe (`POST` revokes marketing consent + records suppression; `GET` renders confirmation form). |
| `GET /t/o/{token}.gif` | Signed email open-tracking pixel (1×1 transparent GIF, `Cache-Control: no-store`). |
| `GET /t/c/{token}` | Signed email CTA click redirect (`302` to server-stored `Link.URL`, ignoring query params). |

## Erasure & Schema

`Inbox.EraseUserTx(ctx, tx, scope, id)` (and `DELETE /v1/profiles/{user_id}` / `client.EraseUser`) erases a customer atomically in one PostgreSQL transaction across inbox notifications, feedback text, outbox + hashed suppressions, profiles (leaving an `erased_at` tombstone fencing future writes), events + visitor links, funnels, and poll votes.

Root `userintelligence.Migrate(ctx, pool, schema)` (or `MigrateDB` for `*sql.DB`) applies all eight migratekit migration chains to a host-named schema, conventionally `crm`, in one call:

| Ledger App | Package | Tables |
| --- | --- | --- |
| `crm_notifications` | `notify/postgres` | `notifications`, `notification_recipients`, `notification_app_erasures` |
| `crm_feedback` | `feedback/postgres` | `feedback` |
| `crm_outbox` | `outbox` | `outbox`, `suppressions`, `outbox_inbound_messages` |
| `crm_journey` | `journey/postgres` | `journey_events`, `journey_visitor_links`, `journey_funnels` |
| `crm_polls` | `polls/postgres` | `poll_questions`, `poll_options`, `poll_votes` |
| `crm_profiles` | `profiles/postgres` | `profiles` |
| `crm_behavior` | `behavior/postgres` | `behavior_events`, `behavior_visitor_links` |
| `crm_catalog` | `catalog/postgres` | `catalog_items` |

Applied migrations never change; `userintelligence.Validate(ctx, pool, schema)` checks all eight chains read-only without creating the schema.

## UI Package (`@openrails/user-intelligence-ui`)

`@openrails/user-intelligence-ui` (`sdk/ui`) provides browser clients, React hooks, and themeable components. It needs no auth library: each client takes a base URL and the host's authenticating `fetch`, `getAccessToken`, `apiKey`, or custom `headers`.

Install with `npm install @openrails/user-intelligence-ui`; React components require React 19, while `/client`, `/events`, `/analytics`, and `/discovery` have zero React dependencies. It shares the Go module's version: a `vX.Y.Z` tag on `master` publishes it to npm as `X.Y.Z` ([RELEASING.md](RELEASING.md)).

### Unified Browser Event Tracker (`@openrails/user-intelligence-ui/events`)

```tsx
import { createEventTracker } from "@openrails/user-intelligence-ui/events"
import { useEventTracker } from "@openrails/user-intelligence-ui/react"

const events = createEventTracker({
  baseUrl: "/api/v1",
  getAccessToken: () => auth.getAccessToken(),
})

// Automatically calls POST /identify once when the viewer transitions to authenticated:
useEventTracker(events, { userId: session?.userId, authenticated: Boolean(session) })

// Content engagement & search/recommendation click attribution:
await events.track({
  event: "content_viewed",
  item_id: "gal_123",
  request_id: feedResponse.request_id,
  position: 0,
  result_count: feedResponse.items.length,
})

// Batch ingestion with partial-failure reporting ({accepted, rejected, events}):
const res = await events.trackBatch([
  { event: "content_progress", item_id: "gal_123", value: 0.5 },
  { event: "content_completed", item_id: "gal_123", value: 1.0 },
])

// Fire-and-forget funnel helpers (keepalive: true, never throw):
void events.trackPageView({ path: "/pricing", productKey: "pro" })
void events.trackCTA({ cta: "start_trial", productKey: "pro", priceId: "price_monthly" })
void events.trackAuthStarted({ trigger: "cta_gate", productKey: "pro" })
void events.trackAuthCompleted({ method: "passkey", productKey: "pro" })
void events.trackCheckoutStarted({ productKey: "pro", value: 9.99, valueCurrency: "USD" })

// On logout, rotate anonymous_id so the next visitor starts fresh:
events.resetAnonymousId()
```

`createEventTracker` persists `anonymous_id` in `sessionStorage` under `"openrails.ui.anonymous_id"` with a transparent one-time read fallback from legacy `"openrails.journey.visitor_id"` so existing browser sessions keep continuity during upgrades.

### Inbox & Feedback Components

```tsx
import "@openrails/user-intelligence-ui/styles.css"
import { createInboxClient, FeedbackBox, NotificationBell, NotificationInbox } from "@openrails/user-intelligence-ui"
import { de } from "@openrails/user-intelligence-ui/locales/de"

const client = useMemo(() => createInboxClient({ baseUrl: "/api/inbox", fetch: auth.fetch }), [userId])
<NotificationBell client={client} renderItem={renderItem} appearance={{ theme: "inherit" }} messages={de} />
<FeedbackBox client={client} prompt="cancellation" subject={{ system: "openrails", type: "subscription", id: subscriptionId }}
  messages={{ feedbackLabel: "Why are you canceling?" }} onSubmitted={close} />
```

### Package Exports

| Import | Contents |
| --- | --- |
| `@openrails/user-intelligence-ui` | `NotificationInbox`, `NotificationBell`, `FeedbackBox`, `EmailAnalyticsDashboard`, `SearchAndEventsDashboard`, `Poll`, `PollsAdmin`, `FunnelsAdmin`, English messages, and everything below. |
| `@openrails/user-intelligence-ui/react` | `useNotificationInbox`, `useNotificationUnread`, `useEventTracker`, `useEmailAnalytics`, `useSearchAndEventsAnalytics`, `Poll`, `PollsAdmin`, `FunnelsAdmin`, `EmailAnalyticsDashboard`, `SearchAndEventsDashboard`. |
| `@openrails/user-intelligence-ui/client` | `createInboxClient`, `createEventTracker`, `createPollsClient`, `createPollsAdminClient`, `createEmailAnalyticsClient`, `createSearchAndEventsAnalyticsClient`, `createFunnelsAdminClient`, `createDiscoveryClient`, `InboxError` / `UserIntelligenceError`, and all wire types; no React. |
| `@openrails/user-intelligence-ui/events` | `createEventTracker`, `DEFAULT_ANONYMOUS_ID_STORAGE_KEY`, `EventTracker`, `EventInput`, `EventBatchResult`, `BatchRejection`, `IdentifyResult`, and funnel helper types; no React. |
| `@openrails/user-intelligence-ui/polls` | `createPollsClient`, `createPollsAdminClient`, `Poll`, `PollsAdmin`, and poll wire types (`anonymous_id` / `X-Anonymous-Id`). |
| `@openrails/user-intelligence-ui/funnels` | `createFunnelsAdminClient`, `FunnelsAdmin`, and journey funnel wire types. |
| `@openrails/user-intelligence-ui/analytics` | `createEmailAnalyticsClient` (`getSummary`, `listDeliveries`), `createSearchAndEventsAnalyticsClient` (`getSearchSummary`, `getEventUsage`), `EmailAnalyticsDashboard`, `SearchAndEventsDashboard`, and search/event/outreach wire types. |
| `@openrails/user-intelligence-ui/locales/{de,es,ja,ko,zh}` | Message bundles for `messages`. |
| `@openrails/user-intelligence-ui/styles.css` | Scoped stylesheet under `.uii`; import once. |

- `data` on notifications passes through unescaped: a `renderItem` must never inject HTML unsanitized.
- `appearance.theme` is `light`, `dark`, `auto` (default), or `inherit` (reads host shadcn tokens and `.dark` class). `appearance.variables` overrides `--uii-*` tokens.
- `pnpm check` typechecks, lints, and builds; `pnpm test` runs browser tests against `sdk/ui/e2e/server` on a disposable schema in `USER_INTELLIGENCE_TEST_URL`.
