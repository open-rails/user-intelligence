# User Intelligence

User Intelligence is the CRM and unified customer core of a site's customers: their inbox, feedback, outbound email/SMS, customer profiles, behavioral event plane, buying-funnel journeys, and polls. The core module is completely independent of the host's authentication system — the host proves who a customer is and gives this library a stable UUID.

| Package | What it holds |
| --- | --- |
| `github.com/open-rails/user-intelligence` | Root migration facade: `Migrate`, `MigrateDB`, and `Validate` running all 8 PostgreSQL schema chains in one call. |
| `inbox` | What a host mounts: the inbox's and feedback's HTTP routes, the producers it admits, the notices it also sends by email or SMS, and the host's server-side access. |
| `notify` | The inbox's own types: `Item`, `Mutation`, `Producer` binding, and the `Directory` identity plug-in. Producers publish through `github.com/open-rails/helpers/notify.Publisher`, which the inbox implements. |
| `notify/postgres` | The inbox on the host's PostgreSQL pool: notices and work items, read, dismissal and workflow state, erasure. |
| `feedback` | Customer feedback: free-text answers to a prompt about a subject, the `Input` to record and the `Answer` stored. |
| `feedback/postgres` | The answers on the host's PostgreSQL pool: append-only, listed by customer, prompt, subject and time, erasure. |
| `outbox` | User Intelligence's message queue (`github.com/open-rails/helpers/message`): `Email()` and `SMS()` are its `message.Sender`s; it sends each message through the host's direct email or SMS sender, retries, tracks email opens/clicks, serves operator analytics, and keeps the record; a sensitive message is sent at once and kept without address or content. |
| `journey` / `journey/postgres` | Passive high-intent buying-funnel telemetry (`POST /events`, `POST /identify`), first-link-wins anonymous visitor stitching, funnel conversion queries, objective drop-off classification, retention pruning, and erasure. |
| `polls` / `polls/postgres` | Single-select and multi-select polls (`max_choices >= 1`), optional external subject attachment, authenticated or privacy-preserving anonymous voting, exact unique-voter shares, HTTP routes (`GET /questions`, `GET /questions/{id}`, `POST /questions/{id}/vote`), and erasure. |
| `profiles` / `profiles/postgres` | Unified customer profiles: bounded non-PII JSONB traits, billing state snapshot, per-channel and per-topic opt-in consent, proactive outreach guardrails (`CanSendProactive`), rolling 30-day send counters, and erasure tombstones fencing future writes. |
| `behavior` / `behavior/postgres` | Unified customer behavioral event plane absorbing content interactions (views, progress, completions, favorites, reactions, searches, reports) and buying-funnel events, with high-entropy 32-byte SHA-256 visitor hashing, PII-stripped JSONB properties, `POST /events` + `POST /identify` HTTP handler, user memory timelines (`ListByUser`), recent-subject aggregation (`RecentSubjects`), erasure, and bounded `SKIP LOCKED` retention pruning. |
| `catalog` / `catalog/postgres` | Lightweight content catalog metadata (`Item`, `DeleteRef`, `ListFilter`, `Store`) synced by host apps for popularity rankings, personalized recommendations, and search (GIN indexes on `tags`, `creators`, and `search_tsv`). Pure-Go domain package with zero PostgreSQL imports. |
| `recommend` | Pluggable intelligence read contracts (`Ranker`, `Recommender`, `Searcher`, `Engine`) and deterministic `Baseline` implementation over `catalog.Store` + `behavior.Store` (weighted age-decayed popularity rankings, tag/creator affinity recommendations with `ExcludeSeen`/`ExcludeIDs` and cold-start fallback, and affinity-boosted search). Pure Go, zero PostgreSQL imports. |
| `embedded` | In-process User Intelligence engine (`embedded.New`, `embedded.NewWithStores`, `Engine.Scope(scope) *client.Client`, `Start`/`Close`, `EraseUserTx`) mirroring OpenRails' embedded architecture: zero HTTP, zero JSON, zero network hops. |
| `server` / `cmd/user-intelligence-server` | Standalone external HTTP service with scope-bound API key auth (`service`, `ingest`, `admin`), `X-UI-Expected-Scope` / `X-UI-Bound-Scope` scope-binding guard, `/livez` + `/readyz` probes, atomic cross-subsystem GDPR erasure (`DELETE /v1/profiles/{user_id}`), catalog/intelligence endpoints (`PUT`/`DELETE /v1/catalog/items`, `POST /v1/rankings`, `POST /v1/recommend`, `POST /v1/search`), and REST endpoints for every subsystem. |
| `client` | Unified, zero-PostgreSQL Go SDK (`github.com/open-rails/user-intelligence/client`): one `*client.Client` handle works identically against an in-process `embedded.Engine` (`NewWithBackend` / `Engine.Scope`) or a remote standalone/SaaS HTTP server (`New` with scope-binding verification, typed `*APIError`, and no-redirect HTTP transport). |
| `ingest/openrails` | Zero-PostgreSQL OpenRails commerce & billing event ingester (`MapEvent`, `IngestEvent`, Standard Webhooks `NewWebhookHandler`) recording `commerce.*` behavioral events and profile billing snapshots into any `*client.Client`. |
| `ingest/contentkit` | Zero-PostgreSQL ContentKit catalog event syncer (`HTTPEventSource`, `CatalogSyncer` with per-item coalescing and `ErrCursorExpired` resync) and app-side pull-through `LazyRankingsCache` (TTL, singleflight deduplication, stale fallback, `SnapshotWriter`). |
| `webhook` | Stdlib-only, zero-PostgreSQL HMAC-SHA256 signed outbound webhook dispatcher and verifier (`X-UI-Timestamp`, `X-UI-Signature: v1=...`, replay protection, SSRF-safe dialer, no redirects). |
| `adapters/authkit` | Separate Go module (`github.com/open-rails/user-intelligence/adapters/authkit`) wiring AuthKit identity, directory lookups, and `Deps.OnPurge` erasure to User Intelligence without coupling the core module to AuthKit. |
| `sdk/ui` | `@openrails/user-intelligence-ui`: browser clients, React hooks, and components for the inbox, feedback, behavior event plane, journey tracker, polls, and email analytics. |

## Unified Client Architecture & Deployment Modes

Mirroring OpenRails' unified client design, host application servers program against a single `*client.Client` handle (`github.com/open-rails/user-intelligence/client`) regardless of whether User Intelligence runs **in-process** or as a **remote standalone/SaaS server**. An embedded-vs-remote parity suite (`embedded/parity_test.go`, `embedded/postgres_test.go`) verifies that both modes return identical results across profiles, catalog, behavior, rankings, recommendations, search, feedback, polls, and erasure.

### Server-Side Read & Hydration Flow

The primary read/hydration path is **`frontend → app-server → user-intelligence`** (never browser-direct ID hydration):

1. The host application server syncs lightweight content metadata via `UpsertCatalogItems` / `DeleteCatalogItems` (IDs, titles, tags, creators, language, active flag — no media URLs or paywall rules).
2. `Rankings`, `Recommend`, and `Search` are strictly **server-to-server** (`RoleService` / `RoleAdmin` in standalone mode; `RoleIngest` is rejected with `403 Forbidden`) or **in-process** via `embedded.Engine.Scope(scope)`. On page/feed requests, the host application server receives ranked content IDs + scores + reasons + a UUIDv7 `RequestID` (for click/purchase attribution), caches ranked IDs if desired, applies site business rules (paywalls, entitlements, geo/NSFW/visibility filters), and hydrates media URLs from its own DB/CDN in a **single browser round-trip**.
3. `RoleIngest` remains dedicated to fire-and-forget browser/edge telemetry writes (`POST /v1/behavior/events`, `POST /v1/behavior/identify`, `/v1/journey/*`) and self-contained CRM reads (`/v1/polls/*`).

### 1. Embedded In-Process Engine (Zero Network Hops)

Hosts running User Intelligence inside the same process against a host-owned PostgreSQL pool construct one `*embedded.Engine` and hand each site/tenant a cheap, concurrency-safe `*client.Client` via `Engine.Scope(scope)` — zero HTTP, zero JSON serialization, zero network hops:

```go
eng, err := embedded.New(ctx, embedded.Config{
	Schema: "crm", // runs all 8 migration chains (or set SkipMigrations: true for read-only Validate)
}, embedded.Deps{Postgres: pool})
if err != nil {
	return err
}
_ = eng.Start(ctx) // runs behavior & journey retention pruners in the background
defer eng.Close(context.Background())

ui := eng.Scope("site-main") // *client.Client — identical API to client.New(...)
if err := ui.UpsertCatalogItems(ctx, catalog.Item{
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

Run `cmd/user-intelligence-server` as an external service backed by its own PostgreSQL database. Host backends talk to it over HTTP using `client.New(...)` (zero PostgreSQL driver imports), verify signed outbound webhooks with `github.com/open-rails/user-intelligence/webhook`, and send browser telemetry directly with `@openrails/user-intelligence-ui`.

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
	UserID:  userID,
	Traits:  map[string]any{"tier": "pro"},
	Billing: &profiles.Billing{Status: "active", PlanKey: "pro_monthly", Active: true},
	Consent: &profiles.Consent{EmailMarketing: true, ProactiveOutreach: true},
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

### Direct Package Wiring (Custom Embedded Hosts)

Hosts that only want individual subsystems or custom HTTP handlers can also apply all eight schema chains with `userintelligence.Migrate(ctx, pool, "crm")` and wire the `*/postgres` stores and HTTP handlers (`inbox.Inbox.Handler`, `behavior.Handler`, `journey.Handler`, `polls.Handler`, `polls.AdminHandler`, `outbox.Outbox.AnalyticsHandler`) directly onto their own router.

## Automatic Ingestion & Lazy Rankings Cache

User Intelligence provides zero-PostgreSQL ingestion helpers that target any `*client.Client` (embedded or remote), plus built-in Standard Webhooks receivers on the standalone server:

- **OpenRails commerce ingestion (`ingest/openrails`)**: Call `openrails.IngestEvent(ctx, uiClient, evt)` in-process or mount `openrails.NewWebhookHandler(...)` to map checkout, subscription, payment failure, and refund events into `commerce.*` behavioral events and `profiles.Billing` snapshots.
- **AuthKit profile & erasure sync (`adapters/authkit`)**: Tail AuthKit's event stream with `authkit.NewAccountEventTailer(...)` (or wire `authkit.AccountEventHandler` / `authkit.NewWebhookHandler`) to sync strictly non-PII account traits (`locale`, `username`, `email_verified`, `phone_verified`, `account_status` — never raw email/phone) and trigger atomic GDPR erasure on `user.purged`.
- **ContentKit catalog sync & lazy rankings cache (`ingest/contentkit`)**:
  - `contentkit.CatalogSyncer` polls ContentKit's `GET /v1/events` (`HTTPEventSource` or a custom `EventSource`), coalesces `content.created`/`published`/`updated`/`restored` vs `content.unpublished`/`deleted`/`purged` per `(kind, content_id)`, hydrates lightweight metadata via `ItemHydrator`, writes to `*client.Client`, advances the cursor only after sink writes succeed, and recovers cleanly via `OnCursorExpired` on HTTP `410` / `event_cursor_expired`.
  - `contentkit.LazyRankingsCache` implements the app-side pull-through cache (`frontend → app-server → user-intelligence`; User Intelligence never pushes rankings into apps): per-key TTL (default `5m`), singleflight deduplication on concurrent misses, optional `MaxStale` fallback, and lazy `SnapshotWriter` / `OnRefresh` callbacks (e.g. to populate Redis or ContentKit's `PutRankingSnapshot`).
- **Standalone server webhook receivers (`server`)**: Configure `OpenRailsWebhooks` and/or `AuthKitWebhooks` on `server.Config` (or `server.PostgresConfig`) to expose `POST /v1/webhooks/openrails` and `POST /v1/webhooks/authkit`. Each `whsec_` Standard Webhooks signing secret binds cryptographically to a fixed tenant `Scope` (supporting multiple secrets per scope for zero-downtime rotation); payload scope fields are never trusted, AuthKit `user.purged` / `user.deleted` / `account.purged` triggers atomic GDPR erasure in the bound scope, unconfigured endpoints return `503 not_configured`, and invalid/expired signatures return `401`.

## Mounting the inbox

`inbox.New` takes the schema `notify/postgres` and `feedback/postgres` migrated, this deployment's app and every producer the host admits. `Handler` serves the routes; the host's identity function says who each request is.

```go
in, err := inbox.New(inbox.Config{
	Pool: pool, Schema: "crm", AppID: "site-one", Directory: accounts,
	Producers: []inbox.Producer{
		{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: merchantID}, Visibility: notify.VisibilityTenant},
		{Name: "comments", Origin: notify.OriginScope{System: "contentkit", Scope: "site"}, Visibility: notify.VisibilityApp,
			Webhook: &inbox.Webhook{Scope: tenantScope, Secrets: []string{commentsSecret}}},
	},
})
identify := func(r *http.Request) (inbox.Viewer, error) {
	claims, ok := verify.ClaimsFromContext(r.Context()) // the host's own auth; here AuthKit's
	if !ok {
		return inbox.Viewer{}, inbox.ErrUnauthenticated
	}
	v := inbox.Viewer{Scope: tenantScope}
	if claims.IsUser() { // the user's own sign-in, never an API key or personal token
		v.UserID = claims.UserID
	}
	return v, nil
}
mux.Handle("/api/inbox/", http.StripPrefix("/api/inbox", in.Handler(identify)))
```

| Route | |
| --- | --- |
| `GET /me/notifications?limit=&cursor=&unread=&dismissed=` | The signed-in user's page, newest first: `{items, next_cursor}`. |
| `GET /me/notifications/{id}` | One notification. |
| `PUT` / `DELETE /me/notifications/{id}/read` | Mark read or unread. |
| `PUT` / `DELETE /me/notifications/{id}/dismiss` | Archive or restore. |
| `POST /me/feedback` | The signed-in user's answer, `{prompt, subject, text}`: 201 with `{id, prompt, subject, text, created_at}`. |
| `POST /notifications/{producer}` | A remote producer's batch, `{"mutations": [...]}`, signed with its `Webhook` secret; it applies in the webhook's `Scope`. |
| `GET` / `POST /unsubscribe/{token}` | Marketing email's one-click unsubscribe, with `Config.Unsubscribe`: a POST clears the person's marketing flag, a GET shows the form that posts. |
| `GET /t/o/{token}.gif` | Signed email open-tracking pixel (1×1 transparent GIF, `Cache-Control: no-store`), mounted when `Config.Outbox` configures `TrackingBaseURL` and `TrackingSecret`. |
| `GET /t/c/{token}` | Signed email CTA click redirect (`302` to the server-stored `Link.URL`, ignoring query params), mounted when `Config.Outbox` configures tracking. |

- `Viewer.Scope` is the tenant's inbox namespace. `Viewer.UserID` is the user's UUID, set only when the user signed in themselves: an API key, personal access token or delegated token never reads a user's inbox. The `/me` routes act on that user only; another user's notification is 404. The producer route never calls `identify`: its signature is its credential.
- A notification is `{id, kind, data, origin{system,scope,id}, severity, status, action_requested, created_at, updated_at, read_at, dismissed_at, resolved_at, revision}`; `revision` is what `Store.Transition` takes. Errors are `{"error": {"code", "message"}}` with codes `unauthenticated`, `forbidden`, `not_found`, `invalid_request`, `conflict`, `malformed_batch`, `invalid_signature`, `stale_timestamp`, `payload_too_large`, `unsupported_media_type` and `internal_error`.
- Reads show tenant-wide notifications and those of `Config.AppID`. Reading never resolves the work an item describes.
- The handler does no rate limiting, CORS or CSRF protection: mount it behind the host's own. AuthKit's former inbox budgets are a reference: 120 reads, 120 read or dismiss changes and 300 producer batches a minute per caller; 10 feedback answers a minute per user is ample.
- Any body cap in front of `POST /notifications/{producer}` must admit `webhook.MaxBatchBytes` (8 MiB). A smaller cap answers 500 and the sender retries until it is raised.
- `Inbox.Store(scope)` is the same inbox for the host's server-side reads, read and dismissal changes, workflow transitions and erasure.

## Customer feedback

An answer is the customer's own words: free text, never a reason code. Each is one row, appended and never overwritten: the scope, the customer's ID (the inbox's recipient identity), the `prompt` that asked (such as `cancellation`), an optional `subject` it is about (`{system, type, id}`, such as an OpenRails subscription: a reference nothing checks), the text (1-5000 characters, trimmed), the producer that recorded it and `created_at`.

The box posts `POST /me/feedback` as the signed-in user, recorded with producer `customer`; its subject is the customer's claim, kept as context. A host's server records and reads answers through `Inbox.Feedback(scope)`:

```go
answers, err := in.Feedback(tenantScope)
a, err := answers.Record(ctx, feedback.Input{ID: stableID, CustomerID: userID, Prompt: "cancellation",
	Subject: &feedback.Subject{System: "openrails", Type: "subscription", ID: subscriptionID}, Text: text, Producer: "openrails"})
page, err := answers.List(ctx, feedback.ListOptions{Prompt: "cancellation", Since: monthStart, Limit: 100})
```

- An import passes a stable `ID`, such as a UUIDv5 of its source record: a rerun records nothing twice and never revives erased text. Without one an answer takes a UUIDv7. `RecordTx` records in the host's transaction.
- `List` filters by customer, prompt, subject and `Since <= created_at < Before`, newest first, as `{answers, next_cursor}`; a cursor belongs to its scope and filters. Erased answers are listed without their text.
- Staff read through the Go API only: the handler has no staff route, so a host serves `List` behind its own staff permission.

## Identity

- A recipient ID is a UUID. Every spelling is stored in canonical lowercase form (`helpers/notify.CanonicalID`), so publisher and store agree.
- A producer's namespace and visibility are fixed where it is declared (`inbox.Producer`, `notify.Producer.Bind`); a batch cannot choose its own. Each producer has an origin of its own (`inbox.New` refuses two on one), since an item's identity is its origin. An origin's visibility never changes; give a producer a new origin scope to change it.
- `Config.Directory` reports which users exist and which are deleted but restorable. Missing users receive nothing; deleted ones receive only withdrawals, so a restore revives nothing. Operator queues are never looked up.
- A host that signs customers in with AuthKit passes AuthKit account IDs, implements `Directory` over its accounts and builds the `Viewer` from the verified session.

## Producers and delivery

A notice is current state under a deterministic ID the producer builds, such as `subscription:<id>:payment_method_failed`. The producer publishes the current content whenever it changes and withdraws the notice once the problem is fixed. Each change carries the producer's `Sequence` for that notice: positive and strictly increasing in the producer's commit order, such as the time of the fact behind it in microseconds. The inbox applies a change only past the notice's stored sequence, so a delayed or retried older change never undoes a newer one and a replay changes nothing. A batch names each notice once.

- A publication over a shown notice updates it in place and marks it unread again, in case its recipient missed the change; `inbox.Config.QuietUpdates` keeps it read. An update is never a second notification, and the same content published again changes nothing.
- A withdrawal, even of a notice never published, is kept as a tombstone with its sequence. An older publication delivered after it stays hidden; a newer one is a new problem and shows again, unread.

The producer contract is Helpers' `notify` (`github.com/open-rails/helpers/notify`, imported below as `hnotify`; its `webhook` package is the signed HTTP transport). The producer retries delivery itself, from its own job queue: every transport is one attempt. An error wrapping `hnotify.ErrInvalid` or `hnotify.ErrConflict` is the batch's own fault and no retry fixes it; retry any other, `notify.ErrMisconfigured` (the receiver's configuration fault) included.

A producer on the inbox's database publishes in process. Supply its transaction to commit the notification with its own change; a refused batch rolls back only its own savepoint.

```go
billing, err := in.Publisher("site", "billing")
key := "subscription:" + id + ":payment_method_failed"
err = billing.Publish(ctx, []hnotify.Publication{{RecipientID: userID, ID: key, Sequence: seq, Kind: "payment_method_failed", Data: data, CreatedAt: failedAt}}, tx)
err = billing.Withdraw(ctx, []hnotify.Withdrawal{{RecipientID: userID, ID: key, Sequence: later}}, tx)
```

A producer elsewhere posts to the inbox's producer route with `webhook.NewPublisher`, signed per [Standard Webhooks](https://www.standardwebhooks.com): `webhook-id`, `webhook-timestamp` and `webhook-signature` (HMAC-SHA256 of `id.timestamp.body`). The host declares the producer with a `Webhook`: the scope its batches apply in and its secrets, `whsec_` and the base64 of 24-64 random bytes (`webhook.NewSecret`); list the new secret beside the old while rotating. It joins no transaction.

```go
comments, err := webhook.NewPublisher(webhook.Config{BaseURL: "https://accounts.example/api/inbox", Producer: "comments", Secret: secret})
err = comments.Publish(ctx, []hnotify.Publication{{RecipientID: userID, ID: key, Sequence: seq, Kind: "comment.reply", Data: data, CreatedAt: at}})
```

- The route refuses missing or malformed signature headers (401 `invalid_signature`) and a timestamp more than `webhook.Tolerance` (five minutes) from its clock (401 `stale_timestamp`) before it reads the body (`webhook.CheckHeaders`), then a signature no secret made over the body it read, at most `webhook.MaxBatchBytes`; each attempt is signed anew. A message's `webhook-id` is a digest of its body, so a retry keeps it; the inbox keeps no record of ids, since the sequences already make a redelivery change nothing.
- Only the inbox's own refusals, 400 `invalid_request` and 409 `conflict`, are final. Every other answer is retried, including a refused signature, a proxy's 400 or 413, a body the receiver cannot decode (`malformed_batch`) and a 5xx. Producers are refused at publication for anything the inbox would refuse, such as U+0000 in `data`.

## Sending notices

A producer's `Rules` also send its notices of a kind by email, SMS or both, through the `outbox`, when a publication shows one: its first, or one after a withdrawal. An update sends nothing more (it marks the notice unread again), a replay changes nothing, and a withdrawal deletes the sends still queued. A kind without a rule stays in the inbox.

```go
out, err := outbox.New(outbox.Config{Pool: pool, Schema: "crm", Scope: "site", Email: mail, SMS: sms})
in, err := inbox.New(inbox.Config{Pool: pool, Schema: "crm", Directory: accounts, Outbox: out, Contacts: contacts,
	Unsubscribe: &inbox.Unsubscribe{BaseURL: "https://shop.example/api/inbox", Secrets: []string{unsubscribeSecret}},
	Producers: []inbox.Producer{{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: merchantID}, Visibility: notify.VisibilityTenant,
		Webhook: &inbox.Webhook{Scope: "site", Secrets: []string{billingSecret}},
		Rules: map[string]inbox.Rule{"openrails.payment_method_failed": {Email: true, SMS: true}, "openrails.offer": {Email: true, Marketing: true}}}},
})
go out.Run(ctx)
```

- A rule key is an exact kind (such as `"openrails.payment_method_failed"`), a prefix wildcard (`"openrails.*"` matching `"openrails.<event>"`), or `"*"` for every kind from that producer. Exact matches take precedence over prefix wildcards, longer prefix wildcards over shorter ones, and prefix wildcards over `"*"`. SMS is strictly off by default: no SMS is sent unless a matching rule sets `SMS: true`.
- A sent notice's `data` holds its words: `{"title", "body", "sms", "fields": [{"key", "label", "value"}], "link": {"label", "url"}, "locale", "brand"}`; any other key is the inbox's alone, but `livemode`: a notice marked `"livemode": false` (OpenRails' notice of a fact on a test PSP) is shown in the inbox and never emailed or texted. Its kind is the message's category. Optional `"sms"` supplies a concise plain-text override for SMS delivery when the email `body` is longer than the SMS length bound. `brand` picks the email's look (`email.Config.Brands`), such as the merchant's or the site's key. `Config.BrandFrom` sets a per-brand email `From` address (overriding `Producer.From` and the transport default). `Config.Greeting`, when set, prepends a greeting paragraph to emails using the recipient's `Name` from `Contacts` and the resolved BCP-47 locale; when nil, the body is sent unchanged (`Recipient.Name` is still copied onto the queued message). A notice no sender could send, such as one without a title or an SMS exceeding `SMSMaxLength`, is refused (`invalid_request`).
- `Contacts` is the host's directory, a Helpers `message.Contacts` (AuthKit's `Client.Contacts()`): it returns each recipient's name, email and verified E.164 phone, asked with the producer's `Contacts` scope (`message.Scope{Tenant, Issuer}`, defaulting `Tenant` to the notice's origin scope) so a host serving several merchants reads each from its own directory and issuer. Hosts whose directory also tracks `PhoneVerified` or per-customer BCP-47 `Language` pass `Config.RecipientContacts` (or implement `inbox.RecipientContacts` on `Config.Contacts`). Contacts are read outside the applying transaction (before row locks are taken); a channel without an address (or an SMS recipient without a verified E.164 phone) is skipped cleanly.
- Per-customer language resolves in order: `Recipient.Language` (from `RecipientContacts`) → notice `data.locale` → `Config.BrandLocale[brand]` → `Producer.DefaultLocale` → `Config.DefaultLocale` → `"en"`. The resolved BCP-47 tag is passed to `Config.Greeting`, stored on the outbox record (`Record.Locale`), and handed to email and SMS senders. Hosts that localize billing or site copy supply `Config.Renderer` (`inbox.Renderer`), which receives the resolved locale for each channel and automatically falls back from customer language → brand/producer/host default → `"en"` → original notice words when a translation is absent.
- The sends commit with the notice, so the outbox is on the inbox's database. They are queued in the notice's inbox scope (`Outbox.ForScope(scope)`) under the ID `notice:<item ID>:<sequence>`.
- Give no rules to the producer the outbox's `Notices` publishes as: its messages are already sent.

### Transactional and marketing

A rule is transactional unless it says `Marketing`: a receipt, a failed payment or ended access always goes out. A marketing notice goes only to people who opted in: one flag per person, `Store.SetMarketing(ctx, userID, optedIn)` and `Store.Marketing(ctx, userID)` (`OptedIn` and when it last changed). Erasure clears it.

- Every marketing email carries a one-click unsubscribe (RFC 8058): the `List-Unsubscribe` and `List-Unsubscribe-Post` headers and a footer link to `{BaseURL}/unsubscribe/{token}`, signed with the first of `Unsubscribe.Secrets` (`webhook.NewSecret`) and never expiring. A POST there clears the flag; a GET shows the person a form that posts, so a link scanner unsubscribes no one. Keep an old secret listed while its links are in mailboxes.
- A marketing SMS carries no link: Twilio's STOP handling refuses later texts to the number, which the outbox records as a refusal.
- A marketing send already queued when its person unsubscribes still goes out.

## Sending email and SMS

A library that tells a person something (AuthKit's codes, OpenRails' receipts) takes a `message.Sender` from `github.com/open-rails/helpers/message` and never imports User Intelligence. A host wires a direct sender (`message/email` over SMTP, `message/twilio`, or any provider implementing the vendor-neutral `outbox.SMSSender` interface) into this outbox, which sends through them and keeps a record per person.

```go
server, err := smtp.New(smtp.Config{Host: host, Username: user, Password: pass, From: "Shop <support@shop.example>"})
mail, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"}})
// Wire helpers/message/twilio on Config.SMS, or any provider (Twilio, SNS, custom) on Config.SMSSender:
notices, err := in.Publisher("site", "messages") // optional: messages to a user also show in the inbox
out, err := outbox.New(outbox.Config{Pool: pool, Schema: "crm", Scope: "site", Email: mail, SMSSender: twilioAdapter, SMSMaxLength: outbox.DefaultSMSMaxLength, Notices: notices})
go out.Run(ctx)
// out.Email() and out.SMS() are message.Senders: hand each to a library's email or SMS sender
```

- Each channel is its own sender, nil without its direct sender: `Email()` sends to `To.Email`, `SMS()` to `To.Phone` (without it, `message.ErrNoAddress`), and its `CheckHealth` is its direct sender's alone, so an SMS outage never closes a library's email. Both queue in the one outbox.
- SMS enforces safety bounds before queuing or sending: `To.Phone` must be valid E.164 (`outbox.ErrInvalidPhone`), and the rendered plain-text body (`outbox.FormatSMS`) must fit within `Config.SMSMaxLength` (`outbox.DefaultSMSMaxLength`, 160 GSM-7 septets / UTF-16 code units, up to `outbox.MaxSMSLength`; exceeding it returns `outbox.ErrSMSTooLong`). Hosts wiring a custom SMS gateway implement `outbox.SMSSender` (`Send(ctx, outbox.SMSMessage) error`, `CheckHealth(ctx) error`) directly via `Config.SMSSender` or wrap it with `outbox.NewSMSSender`. Direct `Outbox` sends resolve `Message.Locale` via `Message.Locale` → `Config.BrandLocale[brand]` → `Config.DefaultLocale` → `"en"`.
- An outbox needs no sender. Without one it sends nothing (`Email()` and `SMS()` are nil, `QueueTx` refuses) but lists, erases and expires: build it whenever its schema exists, so a host whose mail was removed still erases what was sent before.
- `Send` writes the channel's row and returns; `Run` sends them, at once after a local `Send` and every `Poll` (five seconds) for other processes' and retries. A process claims only the sends on channels it has a sender for, across every scope; the rest wait for one that has. `ForScope(scope)` returns a scoped handle on the same pool, senders and worker wake channel (so a multi-tenant host may omit `Config.Scope` or keep it as a default). A message with an `ID` is queued once per scope, ID and channel. A queued message keeps everything it is sent with, its `Brand`, `From`, `ReplyTo`, `To.Name` and `Unsubscribe` included. `QueueTx` queues in the host's transaction (never a sensitive message, and never as a notice); `CancelTx` deletes a user's queued messages by ID prefix.
- A failed attempt is retried after 30 seconds, doubling to two hours, up to `MaxAttempts` (ten); a refusal (`message.IsRefused`) fails it at once. A worker that dies mid-send leaves its claim for five minutes, then the send is due again: delivery is at least once.
- A sensitive message (a code, a sign-in or reset link) is sent within `Send`, never queued, and recorded with its user, category, channel and outcome only: no address, content or provider text. Its record has a two-second deadline and never fails the send.
- `List` is a user's messages, newest first; `EraseUser`, `EraseUserTx` and `EraseAddress` delete them (call them in the host's account erasure).
- `Run` deletes the sent and failed records older than `Retain` (90 days), in every scope: when it starts, then about hourly, in batches that replicas share. A queued or sending message is never deleted by age.
- With `Notices`, a non-sensitive message to a user whose ID is a UUID is also an inbox notice (`message:<ID>`, kind its category, data its content), committed with the queued send; under one ID, its sends on both channels are one notice.
- Setting `Config.TrackingBaseURL` and `Config.TrackingSecret` (with optional `TrackingPreviousSecrets` for rotation) enables HMAC-signed open-pixel (`/t/o/{token}.gif`) and CTA click-redirect (`/t/c/{token}`) tracking for non-sensitive emails; sensitive messages and SMS are never tracked, and wrapping the SMTP transport with `outbox.WrapSMTPTransport` injects the 1×1 open pixel into rendered HTML emails automatically.
- `Outbox.Summary(ctx, opts)` and `Outbox.AnalyticsHandler(identifyOperator, ...)` (also exposed via `Inbox.EmailAnalyticsHandler`) provide operator-facing per-category delivery counts, open/click rates, recent failures, and optional re-subscribe/recovery conversion attribution against `journey_events` (`Config.JourneySchema`) or a custom `AttributionQuery`.

## Customer profiles

`profiles` and `profiles/postgres` maintain one unified profile per `(scope, user_id)` holding bounded non-PII JSONB `Traits` (<= 8 KiB, rejecting PII/IP/credential keys), a `Billing` snapshot (`Status`, `PlanKey`, `Active`, `UpdatedAt`), per-channel and per-topic opt-in `Consent` (`EmailMarketing`, `SMSMarketing`, `ProactiveOutreach`, `Topics`), and rolling 30-day proactive outreach counters (`LastProactiveAt`, `ProactiveCount30d`).

```go
store, err := profilespg.New(pool, profilespg.Config{Schema: "crm"})
_, err = store.UpsertTraits(ctx, "site", userID, map[string]any{"locale": "en", "tier": "pro"})
_, err = store.SetConsent(ctx, "site", userID, profiles.Consent{
	EmailMarketing:    true,
	ProactiveOutreach: true,
	Topics:            map[string]bool{"recommendations": true},
})
p, err := store.Get(ctx, "site", userID)
if ok, reason := profiles.CanSendProactive(p, "recommendations", time.Now(), 24*time.Hour, 4); ok {
	_, err = store.RecordProactiveSend(ctx, "site", userID, time.Now())
}
```

- `UpsertTraits` merges keys (passing `nil` removes a key). `GetMany` batch-loads up to 1000 profiles in one query.
- `CanSendProactive(p, topic, now, cooldown, max30d)` enforces `!erased`, `ProactiveOutreach` opt-in, strict per-topic opt-in, cooldown window, and 30-day send cap.
- `EraseUserTx` clears traits, billing, consent, and counters and stamps `erased_at = now()` (creating a tombstone even if no profile existed yet), fencing all future writes with `profiles.ErrErased`.

## Behavioral event plane

`behavior` and `behavior/postgres` provide the unified customer behavioral ingestion plane for content interactions (`content_viewed`, `content_progress`, `content_completed`, `content_favorited`, `content_reacted`, `search_performed`, `content_reported`), buying-funnel events (`page_viewed`, `cta_clicked`, `checkout_started`, `checkout_completed`), and extensible custom kinds (`^[a-z][a-z0-9_.]{1,63}$`).

```go
bstore, err := behaviorpg.New(pool, behaviorpg.Config{Schema: "crm"})
mux.Handle("/api/behavior/", http.StripPrefix("/api/behavior", behavior.Handler(bstore, identifyBehavior)))
events, err := bstore.ListByUser(ctx, "site", userID, behavior.ListOptions{SubjectSystem: "contentkit", Limit: 50})
recent, err := bstore.RecentSubjects(ctx, "site", userID, "contentkit", nil, 20)
```

- High-entropy first-party `visitor_id` tokens (>= 16 bytes, no whitespace or control characters) are hashed server-side to 32-byte scope-salted SHA-256 `VisitorHash`; raw tokens, raw IPs, raw User-Agents, emails, phones, and credentials are stripped recursively from `Properties` (bounded <= 4 KiB).
- `behavior.Handler` serves `POST /events` (202 Accepted, strict JSON decoding, server-derived auth identity) and `POST /identify` (204 No Content, authenticated only, first-link-wins visitor stitching with 30-day backfill).
- `EraseUserTx` atomically deletes `behavior_visitor_links RETURNING visitor_hash` and deletes every `behavior_events` row matching `user_id` or any deleted `visitor_hash`. `Prune` sweeps expired unlinked (30d) and linked (180d) events in bounded `FOR UPDATE SKIP LOCKED` batches (up to 1000).

## Journeys, polls, and AuthKit adapter

- **`journey` / `journey/postgres`**: Passive buying-funnel telemetry (`POST /events`, `POST /identify`), server-only billing ingestion (`IngestBillingEvent`), named funnels, objective drop-off classification, and erasure.
- **`polls` / `polls/postgres`**: Single- and multi-select polls (`max_choices >= 1`), optional external `Subject` attachment, authenticated or hashed-visitor voting, exact unique-voter shares, HTTP routes (`GET /questions`, `GET /questions/{id}`, `POST /questions/{id}/vote`), and erasure.
- **`adapters/authkit`**: Separate Go module (`github.com/open-rails/user-intelligence/adapters/authkit`) wiring AuthKit sessions, `UsersClient` directory lookups, trusted-proxy country derivation, and `OnPurge` erasure without adding AuthKit to the root `go.mod`.

## Erasure

`Inbox.EraseUserTx(ctx, tx, scope, id)` erases what User Intelligence holds of a user in one step: it deletes their inbox, fences delayed publications, blanks the text of their feedback (whose rows stay with `erased_at`), deletes their email and SMS outbox records when `Config.Outbox` is set, and runs any registered `Config.Erasers` (`journey`, `polls`, `profiles`, `behavior`) in the same transaction. Call it in the host's account erasure; `Inbox.EraseUser` opens its own transaction. `Store.EraseAppRecipient` erases one app's notifications and leaves tenant-wide ones and feedback. A withdrawal keeps only its sequence, not the content. Erasure also clears the person's marketing flag.

## Schema

Root `userintelligence.Migrate(ctx, pool, schema)` (or `MigrateDB` for `*sql.DB`) applies all eight migratekit migration chains to a host-named schema, conventionally `crm`, in one call:

| Ledger App | Package | Tables |
| --- | --- | --- |
| `crm_notifications` | `notify/postgres` | `notifications`, `notification_recipients`, `notification_app_erasures` |
| `crm_feedback` | `feedback/postgres` | `feedback` |
| `crm_outbox` | `outbox` | `outbox` |
| `crm_journey` | `journey/postgres` | `journey_events`, `journey_visitor_links`, `journey_funnels` |
| `crm_polls` | `polls/postgres` | `poll_questions`, `poll_options`, `poll_votes` |
| `crm_profiles` | `profiles/postgres` | `profiles` |
| `crm_behavior` | `behavior/postgres` | `behavior_events`, `behavior_visitor_links` |
| `crm_catalog` | `catalog/postgres` | `catalog_items` |

Each package also exposes its own `Migrate`, `MigrateDB`, and `Validate` functions if a host only runs a subset. Applied migrations never change; `userintelligence.Validate(ctx, pool, schema)` checks all eight chains read-only without creating the schema.

## UI package

`@openrails/user-intelligence-ui` (`sdk/ui`) provides browser clients, React hooks, and themeable components. It needs no auth library: each client takes the handler's base URL and the host's authenticating `fetch` or headers.

Install it with `npm install @openrails/user-intelligence-ui`; the components need React 19, the `/client`, `/journey`, `/polls`, and `/analytics` entries nothing. It shares the Go module's version: a `vX.Y.Z` tag on master publishes it to npm as `X.Y.Z` ([RELEASING.md](RELEASING.md)).

```tsx
import "@openrails/user-intelligence-ui/styles.css"
import { createInboxClient, FeedbackBox, NotificationBell, NotificationInbox } from "@openrails/user-intelligence-ui"
import { de } from "@openrails/user-intelligence-ui/locales/de"

const client = useMemo(() => createInboxClient({ baseUrl: "/api/inbox", fetch: auth.fetch }), [userId])
<NotificationBell client={client} renderItem={renderItem} appearance={{ theme: "inherit" }} messages={de} />
<FeedbackBox client={client} prompt="cancellation" subject={{ system: "openrails", type: "subscription", id: subscriptionId }}
  messages={{ feedbackLabel: "Why are you canceling?" }} onSubmitted={close} />
```

| Import | Contents |
| --- | --- |
| `@openrails/user-intelligence-ui` | `NotificationInbox`, `NotificationBell`, `FeedbackBox`, `EmailAnalyticsDashboard`, `Poll`, the English messages, and everything below. |
| `@openrails/user-intelligence-ui/react` | `useNotificationInbox`, `useNotificationUnread`, `useJourneyTracker`, `useEmailAnalytics`, `Poll`, `EmailAnalyticsDashboard`. |
| `@openrails/user-intelligence-ui/client` | `createInboxClient` (with `submitFeedback`), `createJourneyTracker`, `createPollsClient`, `createEmailAnalyticsClient`, `InboxError`, and the wire types; no React. |
| `@openrails/user-intelligence-ui/journey` | `createJourneyTracker` and buying-funnel tracker types; no React. |
| `@openrails/user-intelligence-ui/polls` | `createPollsClient` and poll wire types; no React. |
| `@openrails/user-intelligence-ui/analytics` | `createEmailAnalyticsClient` and email analytics wire types; no React. |
| `@openrails/user-intelligence-ui/locales/{de,es,ja,ko,zh}` | Message bundles for `messages`. |
| `@openrails/user-intelligence-ui/styles.css` | The stylesheet, scoped under `.uii`; import it once. |

- A client belongs to one user. Make a new one when the user changes, or call `client.refresh()` after signing in; a 401 shows the inbox's sign-in hint and hides the bell.
- Views read when shown, when the page returns, and after any change made through the client; never on a timer.
- `FeedbackBox` takes `client`, `prompt`, an optional `subject` and `onSubmitted(answer)`: a labelled textarea and a send button, then thanks in their place. `messages.feedbackLabel` is the question shown; remount it with a new `key` to ask again.
- `data` is the producer's and passes through unescaped: a `renderItem` must never inject its HTML unsanitized.
- `appearance.theme` is `light`, `dark`, `auto` (the default) or `inherit`, which reads the host's shadcn tokens and `.dark` class. `appearance.variables` sets `--uii-*` tokens.
- `pnpm check` typechecks, lints and builds; `pnpm test` runs the browser tests against `sdk/ui/e2e/server`, the inbox on a disposable schema in `USER_INTELLIGENCE_TEST_URL`.
