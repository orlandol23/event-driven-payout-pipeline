-- Records waiting to be published, committed together with the change they
-- announce. docs/adr/0001-transactional-outbox.md says why this exists when the
-- claim scan already recovers a lost payout.requested: it does not recover a lost
-- dead letter.

CREATE TABLE outbox (
    -- Assigned at insert, not at commit, so ids do not appear in order. The relay
    -- marks rows one by one and never keeps "the last id I saw" for that reason.
    id           bigint       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        varchar(249) NOT NULL,
    record_key   varchar(255) NOT NULL,
    -- text, not jsonb. jsonb reorders keys and drops whitespace, and what the
    -- transaction decided to say should be what goes on the wire.
    payload      text         NOT NULL,
    headers      jsonb        NOT NULL DEFAULT '{}',
    created_at   timestamptz  NOT NULL,
    published_at timestamptz
);

COMMENT ON COLUMN outbox.published_at IS
    'When the broker acknowledged the record. NULL while it is waiting';

-- The relay asks for the oldest unpublished rows several times a second. Partial,
-- so the index holds the backlog, normally a handful of rows, and not the history.
CREATE INDEX ix_outbox_unpublished
    ON outbox (id)
    WHERE published_at IS NULL;

-- For the retention job, which deletes by age.
CREATE INDEX ix_outbox_published
    ON outbox (published_at)
    WHERE published_at IS NOT NULL;
