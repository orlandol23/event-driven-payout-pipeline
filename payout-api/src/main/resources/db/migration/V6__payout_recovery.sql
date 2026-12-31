-- What an operator needs to put a failed payout back in the queue, and what an
-- auditor needs to see that somebody did.

-- last_error says what the provider answered. failure_kind says whether trying
-- again could ever help, which is a different question and the one a replay asks.
-- NULL on payouts that have not failed, and on ones that failed before this
-- migration: unknown is not the same as retryable, so those are not replayable.
ALTER TABLE payouts
    ADD COLUMN failure_kind varchar(16),
    ADD CONSTRAINT ck_payouts_failure_kind_only_when_failed
        CHECK (failure_kind IS NULL OR status = 'FAILED');

COMMENT ON COLUMN payouts.failure_kind IS
    'permanent or exhausted, as on the dead letter. NULL unless the payout failed after V6';

-- Append only. A replay resets the attempt counter on the payout, so without this
-- table the first round of attempts would leave no trace but old log lines.
CREATE TABLE payout_replays (
    id                bigint        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payout_id         uuid          NOT NULL REFERENCES payouts (id),
    requested_by      varchar(128)  NOT NULL,
    reason            varchar(1024) NOT NULL,
    previous_attempts integer       NOT NULL,
    previous_error    varchar(2048),
    created_at        timestamptz   NOT NULL
);

CREATE INDEX ix_payout_replays_payout ON payout_replays (payout_id);

-- Failed payouts, newest first, for the operator's list. Partial, because it is
-- only ever asked about the failures and those are few.
CREATE INDEX ix_payouts_failed
    ON payouts (updated_at DESC)
    WHERE status = 'FAILED';
