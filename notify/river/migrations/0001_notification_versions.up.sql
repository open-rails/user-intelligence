-- The last version the queue numbered for each notice, in the producer's
-- database. {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.notification_versions (
    recipient uuid NOT NULL,
    id text NOT NULL CHECK (octet_length(id) BETWEEN 1 AND 512),
    version bigint NOT NULL CHECK (version > 0),
    PRIMARY KEY (recipient, id)
);
