-- Marketing consent: one opt-in flag per person, with when it last changed.
-- Transactional notices ignore it; erasure clears it.
ALTER TABLE {{schema}}.notification_recipients
    ADD COLUMN marketing boolean NOT NULL DEFAULT false,
    ADD COLUMN marketing_set_at timestamptz,
    ADD CONSTRAINT notification_recipients_marketing_check CHECK (NOT marketing OR marketing_set_at IS NOT NULL);
