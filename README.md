# User Intelligence

User Intelligence is the CRM of a site's customers: their inbox, the notification delivery queue and delivery receipts. It is independent of the host's authentication system. The host proves who a customer is and gives this library a stable ID.

| Package | What it holds |
| --- | --- |
| `inbox` | The customer inbox a host mounts: its HTTP routes, the producers it admits and the host's server-side access. |
| `notify` | The inbox contract: `Publisher` for producers, `Mutation`, `Producer` binding and the `Directory` identity plug-in. |
| `notify/postgres` | The inbox on the host's PostgreSQL pool: notices and work items, read, dismissal and workflow state, erasure. |
| `notify/river` | Queues publications in the producer's database and delivers them through a `Transport` in the host's River fleet. |
| `delivery/postgres` | Delivery receipts: one per source message and channel, with its attempts and outcome, written in the host's transaction. |
| `sdk/ui` | `@openrails/user-intelligence-ui`: the inbox's browser client, React hooks and components. |

## Mounting the inbox

`inbox.New` takes the migrated schema, this deployment's app and every producer the host admits. `Handler` serves the routes; the host's identity function says who each request is.

```go
in, err := inbox.New(inbox.Config{
	Pool: pool, Schema: "crm", AppID: "site-one", Directory: accounts,
	Producers: []inbox.Producer{
		{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: merchantID}, Visibility: notify.VisibilityTenant},
		{Name: "comments", Origin: notify.OriginScope{System: "contentkit", Scope: "site"}, Visibility: notify.VisibilityApp, Permission: "inbox:publish:comments"},
	},
})
identify := func(r *http.Request) (inbox.Viewer, error) {
	claims, ok := verify.ClaimsFromContext(r.Context()) // the host's own auth; here AuthKit's
	if !ok {
		return inbox.Viewer{}, inbox.ErrUnauthenticated
	}
	// grantsIn: the host's lookup of the credential's grants in this tenant.
	v := inbox.Viewer{Scope: tenantScope, Permissions: grantsIn(tenantScope, claims)}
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
| `POST /notifications/{producer}` | A remote producer's batch, `{"mutations": [...]}`; its `Viewer` must hold the producer's `Permission`. |

- `Viewer.Scope` is the tenant's inbox namespace. `Viewer.UserID` is the user's UUID, set only when the user signed in themselves: an API key, personal access token or delegated token never reads a user's inbox. `Viewer.Permissions` are grants the caller holds in that `Scope`. The `/me` routes act on that user only; another user's notification is 404.
- A notification is `{id, kind, data, origin{system,scope,id}, severity, status, action_requested, created_at, updated_at, read_at, dismissed_at, resolved_at, revision}`; `revision` is what `Store.Transition` takes. Errors are `{"error": {"code", "message"}}` with codes `unauthenticated`, `forbidden`, `not_found`, `invalid_request`, `conflict`, `malformed_batch`, `payload_too_large`, `unsupported_media_type` and `internal_error`.
- Reads show tenant-wide notifications and those of `Config.AppID`. Reading never resolves the work an item describes.
- The handler does no rate limiting, CORS or CSRF protection: mount it behind the host's own. AuthKit's former inbox budgets are a reference: 120 reads, 120 read or dismiss changes and 300 producer batches a minute per caller.
- Any body cap in front of `POST /notifications/{producer}` must admit `notify.MaxBatchBytes` (8 MiB). A smaller cap answers 500 and the sender retries until it is raised.
- `Inbox.Store(scope)` is the same inbox for the host's server-side reads, read and dismissal changes, workflow transitions and erasure.

## Identity

- A recipient ID is a UUID. Every spelling is stored in canonical lowercase form (`notify.CanonicalID`), so publisher and store agree.
- A producer's namespace and visibility are fixed where it is declared (`inbox.Producer`, `notify.Producer.Bind`); a batch cannot choose its own. Each producer has an origin of its own (`inbox.New` refuses two on one), since an item's identity is its origin. An origin's visibility never changes; give a producer a new origin scope to change it.
- `Config.Directory` reports which users exist and which are deleted but restorable. Missing users receive nothing; deleted ones receive only withdrawals, so a restore revives nothing. Operator queues are never looked up.
- A host that signs customers in with AuthKit passes AuthKit account IDs, implements `Directory` over its accounts and builds the `Viewer` from the verified session.

## Producers and delivery

A producer on the inbox's database publishes in process. Supply its transaction to commit the notification with its own change; a refused batch rolls back only its own savepoint.

```go
billing, err := in.Publisher("site", "billing")
err = billing.Publish(ctx, []notify.Publication{{RecipientID: userID, ID: "invoice:" + id, Revision: rev, Kind: "payment_failed", Data: data, CreatedAt: at}}, tx)
err = billing.Withdraw(ctx, []notify.Withdrawal{{RecipientID: userID, ID: "invoice:" + id, Revision: rev + 1}}, tx)
```

A producer elsewhere queues its batches in its own database with `river.NewDelivery`, and `Delivery.RiverJobs` joins the host's River client (`github.com/open-rails/helpers/river`). Each destination is a `river.Transport`: `river.Remote` posts to another process's producer route with a bearer credential, and a local one calls `Inbox.Apply`.

```go
comments, err := river.Remote(river.RemoteConfig{BaseURL: "https://accounts.example/api/inbox", Producer: "comments", Token: serviceToken})
delivery, err := river.NewDelivery(pool, "river", map[string]river.Transport{"accounts": comments}, logger)
publisher, err := delivery.Publisher("accounts")
```

An error wrapping `river.ErrPermanent`, `notify.ErrInvalid` or `notify.ErrConflict` is a fault in the batch and cancels the job. `river.Remote` cancels only on the inbox's own refusals, 400 `invalid_request` and 409 `conflict`; every other answer retries, including a refused credential, a proxy's 400 or 413, a body the receiver cannot decode (`malformed_batch`) and `notify.ErrMisconfigured`, the receiver's own configuration fault. Producers are refused at publication for anything the inbox would refuse, such as U+0000 in `data`.

Every node working the queue needs the same destinations, and a destination is drained before it is removed or renamed. Jobs hold recipients' payloads, and River keeps finished ones (by default 24 hours completed or cancelled, 7 days discarded), so keep the host client's retention periods short.

## Erasure

`Store.EraseRecipientTx(ctx, tx, notify.User(id))` deletes a user's inbox and fences delayed publications; call it in the host's account erasure. `Store.EraseAppRecipient` does the same for one app's notifications and leaves tenant-wide ones. Queued payloads live in each producer's database: erase them there too with `Delivery.EraseRecipientTx`. A withdrawal keeps only its revision, not the content.

## Schema

`notify/postgres.Migrate` and `delivery/postgres.Migrate` apply migratekit migrations (ledger apps `crm_notifications` and `crm_delivery_receipts`) to a schema the host names, conventionally `crm`. The tables are `notifications`, `notification_recipients`, `notification_app_erasures` and `delivery_receipts`. Applied migrations never change; `Validate` checks a schema without writing.

A host that keeps its own schema baseline copies the output of `delivery/postgres.SchemaV1(schema)` into it verbatim instead of running `Migrate`. Those bytes never change; a later change is a new migration.

## UI package

`@openrails/user-intelligence-ui` (`sdk/ui`) is the inbox in the browser. It needs no auth library: the client takes the handler's base URL and the host's authenticating `fetch` or headers.

```tsx
import "@openrails/user-intelligence-ui/styles.css"
import { createInboxClient, NotificationBell, NotificationInbox } from "@openrails/user-intelligence-ui"
import { de } from "@openrails/user-intelligence-ui/locales/de"

const client = useMemo(() => createInboxClient({ baseUrl: "/api/inbox", fetch: auth.fetch }), [userId])
<NotificationBell client={client} renderItem={renderItem} appearance={{ theme: "inherit" }} messages={de} />
```

| Import | Contents |
| --- | --- |
| `@openrails/user-intelligence-ui` | `NotificationInbox`, `NotificationBell`, the English messages, and everything below. |
| `@openrails/user-intelligence-ui/react` | `useNotificationInbox`, `useNotificationUnread`. |
| `@openrails/user-intelligence-ui/client` | `createInboxClient`, `InboxError` and the wire types; no React. |
| `@openrails/user-intelligence-ui/locales/{de,es,ja,ko,zh}` | Message bundles for `messages`. |
| `@openrails/user-intelligence-ui/styles.css` | The stylesheet, scoped under `.uii`; import it once. |

- A client belongs to one user. Make a new one when the user changes, or call `client.refresh()` after signing in; a 401 shows the inbox's sign-in hint and hides the bell.
- Views read when shown, when the page returns, and after any change made through the client; never on a timer.
- `data` is the producer's and passes through unescaped: a `renderItem` must never inject its HTML unsanitized.
- `appearance.theme` is `light`, `dark`, `auto` (the default) or `inherit`, which reads the host's shadcn tokens and `.dark` class. `appearance.variables` sets `--uii-*` tokens.
- `pnpm check` typechecks, lints and builds; `pnpm test` runs the browser tests against `sdk/ui/e2e/server`, the inbox on a disposable schema in `USER_INTELLIGENCE_TEST_URL`.
