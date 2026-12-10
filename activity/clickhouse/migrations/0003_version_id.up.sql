-- Track content version identifier on activity rows (e.g. gallery revision or
-- video encode version) for reading_state resume & change sync. Additive ALTER
-- is idempotent and preserves existing data.

ALTER TABLE activity {{ON_CLUSTER}}
    ADD COLUMN IF NOT EXISTS `version_id` String DEFAULT '' AFTER `content_id`;
