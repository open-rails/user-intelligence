-- Unify all behavioral, funnel, commerce, and custom events onto ClickHouse
-- activity with declarative event/signal metadata and ZSTD-compressed JSON
-- properties. Additive ALTERs are idempotent and preserve existing data.

ALTER TABLE activity {{ON_CLUSTER}}
    ADD COLUMN IF NOT EXISTS `event_id` String DEFAULT '',
    ADD COLUMN IF NOT EXISTS `event` LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS `signal` LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS `currency` LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS `amount` Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS `properties` String DEFAULT '' CODEC(ZSTD(3));

ALTER TABLE activity {{ON_CLUSTER}}
    ADD INDEX IF NOT EXISTS idx_activity_event event TYPE set(256) GRANULARITY 4;
