# User Intelligence

User Intelligence is a CRM library for site hosts. It owns deterministic user-scoped data and workflows, starting with notification publication, inbox state, and delivery. The host supplies stable user IDs and controls authentication, authorization, and account lifecycle.

The `notify` package exposes the producer protocol. `notify/postgres` stores scoped inbox receipts, read and dismissal state, producer revisions, and erasure fences on a host-owned PostgreSQL pool. See the [notification contract](notify/README.md).

The `delivery/postgres` package records scoped delivery outcomes. It joins a host transaction so the receipt can commit with its own business fact and queue job. The host supplies stable IDs and owns its transport and retention.

Hosts can use the CRM independently of an identity provider or AI service. AI-backed features are optional integrations.
