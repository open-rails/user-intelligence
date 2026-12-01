# CRM notification inbox

`github.com/open-rails/user-intelligence/notify` defines the producer-facing `Publisher` and notification types. The host binds the scope, origin and application visibility. It verifies recipient identity and authorization before passing a stable host-scoped user ID to this library.

Use `Publish(ctx, []Publication, tx...)` and `Withdraw(ctx, []Withdrawal, tx...)`. The exact deterministic notification ID and positive producer revision identify source state. Omit the transaction for independent durable acceptance, or supply one non-nil transaction from the publisher's source database. Each batch accepts up to 100 exact identities. Hosts preserve recipient ID spelling. UUID recipients use canonical nonzero UUID strings, matching existing account records.

`notify/postgres` stores inbox receipts on a host-owned PostgreSQL pool. Explicitly call `Migrate` or `MigrateDB` before constructing the store. The inbox uses the existing migratekit app key `authkit_notify` and unchanged migration content, allowing existing schemas enrolled in that ledger to be adopted. `Validate` checks the ledger without writing it.

Read and dismissal state are separate from producer resolution. Withdrawals hide the notice and retain its revision so a delayed publication cannot revive it. An explicit higher revision can reopen a notice. Recipient and app erasure fences guard against delayed publication after deletion.
