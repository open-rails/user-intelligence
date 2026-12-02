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
- The host authenticates each producer and binds its namespace and visibility with `notify.Producer.Bind`; a batch cannot choose its own.
- `postgres.Config.Directory` reports which recipients exist and which are deleted but restorable. Missing recipients receive nothing; deleted ones receive only withdrawals.
- `Store.EraseRecipient` and `Store.EraseAppRecipient` delete items and fence delayed publications. A batch drops erased recipients and applies the rest.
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

An error wrapping `river.ErrPermanent`, `notify.ErrInvalid` or `notify.ErrConflict` cancels the job; any other error retries it.

## Schema

`notify/postgres.Migrate` and `delivery/postgres.Migrate` apply migratekit migrations (ledger apps `crm_notifications` and `crm_delivery_receipts`) to a schema the host names, conventionally `crm`. The tables are `notifications`, `notification_recipients`, `notification_app_erasures` and `delivery_receipts`. Applied migrations never change; `Validate` checks a schema without writing.

A host that keeps its own schema baseline copies `delivery/postgres.SchemaV1(schema)` into it verbatim instead of running `Migrate`. Those bytes never change; a later change is a new migration.
