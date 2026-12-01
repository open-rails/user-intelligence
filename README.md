# User Intelligence

User Intelligence is a CRM library for site hosts. It owns deterministic user-scoped data and workflows, starting with notification publication, inbox state, and delivery. The host supplies stable user IDs and controls authentication, authorization, and account lifecycle.

The `notify` package exposes the producer protocol. `notify/postgres` stores scoped inbox receipts, read and dismissal state, producer revisions, and erasure fences on a host-owned PostgreSQL pool. See the [notification contract](notify/README.md).

Hosts can use the CRM independently of an identity provider or AI service. AI-backed features are optional integrations.
