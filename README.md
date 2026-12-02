# User Intelligence

User Intelligence is the CRM of a site's customers: their inbox, their feedback, the notification delivery queue and delivery receipts. It is independent of the host's authentication system. The host proves who a customer is and gives this library a stable ID.

| Package | What it holds |
| --- | --- |
| `inbox` | What a host mounts: the inbox's and feedback's HTTP routes, the producers it admits and the host's server-side access. |
| `notify` | The inbox contract: `Publisher` for producers, `Mutation`, `Producer` binding and the `Directory` identity plug-in. |
| `notify/postgres` | The inbox on the host's PostgreSQL pool: notices and work items, read, dismissal and workflow state, erasure. |
| `feedback` | Customer feedback: free-text answers to a prompt about a subject, the `Input` to record and the `Answer` stored. |
| `feedback/postgres` | The answers on the host's PostgreSQL pool: append-only, listed by customer, prompt, subject and time, erasure. |
| `notify/river` | Queues publications in the producer's database and delivers them through a `Transport` in the host's River fleet. |
| `delivery/postgres` | Delivery receipts: one per source message and channel, with its attempts and outcome, written in the host's transaction. |
| `sdk/ui` | `@openrails/user-intelligence-ui`: the inbox's browser client, React hooks and components. |

## Mounting the inbox

`inbox.New` takes the schema `notify/postgres` and `feedback/postgres` migrated, this deployment's app and every producer the host admits. `Handler` serves the routes; the host's identity function says who each request is.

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
| `POST /me/feedback` | The signed-in user's answer, `{prompt, subject, text}`: 201 with `{id, prompt, subject, text, created_at}`. |
| `POST /notifications/{producer}` | A remote producer's batch, `{"mutations": [...]}`; its `Viewer` must hold the producer's `Permission`. |

- `Viewer.Scope` is the tenant's inbox namespace. `Viewer.UserID` is the user's UUID, set only when the user signed in themselves: an API key, personal access token or delegated token never reads a user's inbox. `Viewer.Permissions` are grants the caller holds in that `Scope`. The `/me` routes act on that user only; another user's notification is 404.
- A notification is `{id, kind, data, origin{system,scope,id}, severity, status, action_requested, created_at, updated_at, read_at, dismissed_at, resolved_at, revision}`; `revision` is what `Store.Transition` takes. Errors are `{"error": {"code", "message"}}` with codes `unauthenticated`, `forbidden`, `not_found`, `invalid_request`, `conflict`, `malformed_batch`, `payload_too_large`, `unsupported_media_type` and `internal_error`.
- Reads show tenant-wide notifications and those of `Config.AppID`. Reading never resolves the work an item describes.
- The handler does no rate limiting, CORS or CSRF protection: mount it behind the host's own. AuthKit's former inbox budgets are a reference: 120 reads, 120 read or dismiss changes and 300 producer batches a minute per caller; 10 feedback answers a minute per user is ample.
- Any body cap in front of `POST /notifications/{producer}` must admit `notify.MaxBatchBytes` (8 MiB). A smaller cap answers 500 and the sender retries until it is raised.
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

- A recipient ID is a UUID. Every spelling is stored in canonical lowercase form (`notify.CanonicalID`), so publisher and store agree.
- A producer's namespace and visibility are fixed where it is declared (`inbox.Producer`, `notify.Producer.Bind`); a batch cannot choose its own. Each producer has an origin of its own (`inbox.New` refuses two on one), since an item's identity is its origin. An origin's visibility never changes; give a producer a new origin scope to change it.
- `Config.Directory` reports which users exist and which are deleted but restorable. Missing users receive nothing; deleted ones receive only withdrawals, so a restore revives nothing. Operator queues are never looked up.
- A host that signs customers in with AuthKit passes AuthKit account IDs, implements `Directory` over its accounts and builds the `Viewer` from the verified session.

## Producers and delivery

A notice is current state under a deterministic ID the producer builds, such as `subscription:<id>:payment_method_failed`. The producer publishes the current content whenever it changes and withdraws the notice once the problem is fixed. It keeps no state and never numbers versions: its channel numbers each notice's versions as it accepts them, in commit order, so a delayed older version never undoes a newer one. A batch names each notice once.

- A publication over a shown notice updates it in place and marks it unread again, in case its recipient missed the change; `inbox.Config.QuietUpdates` keeps it read. An update is never a second notification, and the same content published again changes nothing.
- A withdrawal, even of a notice never published, is kept as a tombstone. An older publication delivered after it stays hidden; a newer one is a new problem and shows again, unread.

A producer on the inbox's database publishes in process, numbered as it applies. Supply its transaction to commit the notification with its own change; a refused batch rolls back only its own savepoint.

```go
billing, err := in.Publisher("site", "billing")
key := "subscription:" + id + ":payment_method_failed"
err = billing.Publish(ctx, []notify.Publication{{RecipientID: userID, ID: key, Kind: "payment_method_failed", Data: data, CreatedAt: failedAt}}, tx)
err = billing.Withdraw(ctx, []notify.Withdrawal{{RecipientID: userID, ID: key}}, tx)
```

A producer elsewhere queues its batches in its own database with `river.NewDelivery`, and `Delivery.RiverJobs` joins the host's River client (`github.com/open-rails/helpers/river`). Each destination is a `river.Transport`: `river.Remote` posts to another process's producer route with a bearer credential, and a local one calls `Inbox.Apply`.

```go
comments, err := river.Remote(river.RemoteConfig{BaseURL: "https://accounts.example/api/inbox", Producer: "comments", Token: serviceToken})
delivery, err := river.NewDelivery(river.Config{Pool: pool, RiverSchema: "river", Schema: "crm", Destinations: map[string]river.Transport{"accounts": comments}, Logger: logger})
publisher, err := delivery.Publisher("accounts")
```

`river.Migrate` installs `notification_versions` in the producer's database (ledger app `crm_notification_versions`): each notice's last version. A version is that database's clock in microseconds, and always past the notice's last one; the notice's row stays locked until the producer's transaction ends. A restored producer database therefore resumes from its clock, past every version numbered before the restore, provided its clock was not set back. `Delivery.EraseRecipientTx` erases a recipient's versions with their queued payloads.

An error wrapping `river.ErrPermanent`, `notify.ErrInvalid` or `notify.ErrConflict` is a fault in the batch and cancels the job. `river.Remote` cancels only on the inbox's own refusals, 400 `invalid_request` and 409 `conflict`; every other answer retries, including a refused credential, a proxy's 400 or 413, a body the receiver cannot decode (`malformed_batch`) and `notify.ErrMisconfigured`, the receiver's own configuration fault. Producers are refused at publication for anything the inbox would refuse, such as U+0000 in `data`.

Every node working the queue needs the same destinations, and a destination is drained before it is removed or renamed. Jobs hold recipients' payloads, and River keeps finished ones (by default 24 hours completed or cancelled, 7 days discarded), so keep the host client's retention periods short.

## Erasure

`Inbox.EraseUserTx(ctx, tx, scope, id)` erases what User Intelligence holds of a user in one step: it deletes their inbox, fences delayed publications and blanks the text of their feedback, whose rows stay with `erased_at`. Call it in the host's account erasure; `Inbox.EraseUser` opens its own transaction. `Store.EraseAppRecipient` erases one app's notifications and leaves tenant-wide ones and feedback. Queued payloads live in each producer's database: erase them there too with `Delivery.EraseRecipientTx`. A withdrawal keeps only its revision, not the content.

## Schema

`notify/postgres.Migrate`, `feedback/postgres.Migrate` and `delivery/postgres.Migrate` apply migratekit migrations (ledger apps `crm_notifications`, `crm_feedback` and `crm_delivery_receipts`) to a schema the host names, conventionally `crm`; the inbox needs the first two in its schema. The tables are `notifications`, `notification_recipients`, `notification_app_erasures`, `feedback` and `delivery_receipts`. Applied migrations never change; `Validate` checks a schema without writing.

A host that keeps its own schema baseline copies the output of `delivery/postgres.SchemaV1(schema)` and `notify/river.SchemaV1(schema)` into it verbatim instead of running `Migrate`. Those bytes never change; a later change is a new migration.

## UI package

`@openrails/user-intelligence-ui` (`sdk/ui`) is the inbox and the feedback box in the browser. It needs no auth library: the client takes the handler's base URL and the host's authenticating `fetch` or headers.

Install it with `npm install @openrails/user-intelligence-ui`; the components need React 19, the `/client` entry nothing. It shares the Go module's version: a `vX.Y.Z` tag on master publishes it to npm as `X.Y.Z` ([RELEASING.md](RELEASING.md)).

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
| `@openrails/user-intelligence-ui` | `NotificationInbox`, `NotificationBell`, `FeedbackBox`, the English messages, and everything below. |
| `@openrails/user-intelligence-ui/react` | `useNotificationInbox`, `useNotificationUnread`. |
| `@openrails/user-intelligence-ui/client` | `createInboxClient` (with `submitFeedback`), `InboxError` and the wire types; no React. |
| `@openrails/user-intelligence-ui/locales/{de,es,ja,ko,zh}` | Message bundles for `messages`. |
| `@openrails/user-intelligence-ui/styles.css` | The stylesheet, scoped under `.uii`; import it once. |

- A client belongs to one user. Make a new one when the user changes, or call `client.refresh()` after signing in; a 401 shows the inbox's sign-in hint and hides the bell.
- Views read when shown, when the page returns, and after any change made through the client; never on a timer.
- `FeedbackBox` takes `client`, `prompt`, an optional `subject` and `onSubmitted(answer)`: a labelled textarea and a send button, then thanks in their place. `messages.feedbackLabel` is the question shown; remount it with a new `key` to ask again.
- `data` is the producer's and passes through unescaped: a `renderItem` must never inject its HTML unsanitized.
- `appearance.theme` is `light`, `dark`, `auto` (the default) or `inherit`, which reads the host's shadcn tokens and `.dark` class. `appearance.variables` sets `--uii-*` tokens.
- `pnpm check` typechecks, lints and builds; `pnpm test` runs the browser tests against `sdk/ui/e2e/server`, the inbox on a disposable schema in `USER_INTELLIGENCE_TEST_URL`.
