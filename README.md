# User Intelligence

User Intelligence is the CRM of a site's customers: their inbox, the notification delivery queue and delivery receipts. It is independent of the host's authentication system. The host proves who a customer is and gives this library a stable ID.

| Package | What it holds |
| --- | --- |
| `notify` | The inbox contract: `Publisher` for producers, `Mutation`, `Producer` binding and the `Directory` identity plug-in. |
| `notify/postgres` | The inbox on the host's PostgreSQL pool: notices and work items, read, dismissal and workflow state, erasure. |
| `notify/river` | Queues publications in the producer's database and delivers them through a host `Transport` in the host's River fleet. |
| `delivery/postgres` | Delivery receipts: one per source message and channel, with its attempts and outcome, written in the host's transaction. |

## Identity

- A recipient ID is a UUID. Every spelling is stored in canonical lowercase form (`notify.CanonicalID`), so publisher and store agree.
- The host authenticates each producer and binds its namespace and visibility with `notify.Producer.Bind`; a batch cannot choose its own. Call `Producer.Validate` at startup. An origin's visibility never changes; give a producer a new origin scope to change it.
- `postgres.Config.Directory` reports which users exist and which are deleted but restorable. Missing users receive nothing; deleted ones receive only withdrawals. Operator queues are never looked up.
- `Store.EraseRecipient` and `Store.EraseAppRecipient` delete items and fence delayed publications. A batch drops erased recipients and applies the rest. Queued payloads live in each producer's database: erase there too with `Delivery.EraseRecipientTx`. A withdrawal keeps only its revision, not the content.
- A host that signs customers in with AuthKit passes AuthKit account IDs and implements `Directory` over its accounts.

## Transport

`river.NewDelivery` maps destination names to `river.Transport` functions, and `Delivery.RiverJobs` joins the host's River client (`github.com/open-rails/helpers/river`). A transport applies a batch locally or sends it to a remote receiver, which binds and applies it the same way:

```go
local := func(ctx context.Context, batch []notify.Mutation) error {
	bound, err := producer.Bind(batch)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return store.ApplyTx(ctx, tx, bound) })
}
```

An error wrapping `river.ErrPermanent`, `notify.ErrInvalid` or `notify.ErrConflict` is a fault in the batch and cancels the job. Any other error retries it, including `notify.ErrMisconfigured`, the receiver's own configuration fault.

Every node working the queue needs the same destinations, and a destination is drained before it is removed or renamed. Jobs hold recipients' payloads, and River keeps finished ones (by default 24 hours completed or cancelled, 7 days discarded), so keep the host client's retention periods short.

## Schema

`notify/postgres.Migrate` and `delivery/postgres.Migrate` apply migratekit migrations (ledger apps `crm_notifications` and `crm_delivery_receipts`) to a schema the host names, conventionally `crm`. The tables are `notifications`, `notification_recipients`, `notification_app_erasures` and `delivery_receipts`. Applied migrations never change; `Validate` checks a schema without writing.

A host that keeps its own schema baseline copies the output of `delivery/postgres.SchemaV1(schema)` into it verbatim instead of running `Migrate`. Those bytes never change; a later change is a new migration.
