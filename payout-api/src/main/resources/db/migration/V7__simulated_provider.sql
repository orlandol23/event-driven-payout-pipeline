-- The simulated provider's own books, in a schema of its own.
--
-- A real provider keeps these on its side. The stand-in needs them for the same
-- reason a real one does: "one payment per payout id" has to survive a restart, of
-- the provider's process or of ours. They are also what the failure test compares
-- the payouts table against, so nothing in the pipeline reads them.
CREATE SCHEMA simulated_provider;

-- One row per call. The payments are the rows with outcome 'paid'.
CREATE TABLE simulated_provider.calls (
    id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payout_id uuid          NOT NULL,
    amount    numeric(19,4) NOT NULL,
    currency  varchar(3)    NOT NULL,
    outcome   varchar(16)   NOT NULL,
    called_at timestamptz   NOT NULL,

    CONSTRAINT ck_calls_outcome CHECK (outcome IN ('paid', 'repeated', 'unavailable', 'rejected'))
);

-- The provider's idempotency: however many calls, one payment per payout.
CREATE UNIQUE INDEX ux_calls_one_payment_per_payout
    ON simulated_provider.calls (payout_id) WHERE outcome = 'paid';
