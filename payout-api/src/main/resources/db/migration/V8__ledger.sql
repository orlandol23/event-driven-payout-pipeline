-- Where the money is, as opposed to what state the payout is in.
--
-- One row is one movement with both of its sides on it, so a movement that takes
-- from one account and gives to none cannot be written down. That is the double
-- entry rule as a table shape, not as a check somebody has to remember.
CREATE TABLE ledger_transfers (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payout_id      uuid          NOT NULL REFERENCES payouts (id),
    kind           varchar(16)   NOT NULL,
    debit_account  varchar(32)   NOT NULL,
    credit_account varchar(32)   NOT NULL,
    amount         numeric(19,4) NOT NULL,
    currency       varchar(3)    NOT NULL,
    posted_at      timestamptz   NOT NULL,

    CONSTRAINT ck_ledger_amount_positive CHECK (amount > 0),

    -- The whole chart of accounts, and the only movements there are.
    CONSTRAINT ck_ledger_movement CHECK ((kind, debit_account, credit_account) IN (
        ('accepted',  'client:funds',      'payouts:in_flight'),
        ('confirmed', 'payouts:in_flight', 'provider:account'),
        ('failed',    'payouts:in_flight', 'client:funds'),
        ('replayed',  'client:funds',      'payouts:in_flight')))
);

COMMENT ON TABLE ledger_transfers IS
    'Append-only. A mistake is corrected by a new row, never by changing an old one';

-- However the code goes wrong, a payout is not booked as paid twice.
CREATE UNIQUE INDEX ux_ledger_confirmed_once ON ledger_transfers (payout_id) WHERE kind = 'confirmed';
CREATE INDEX ix_ledger_payout ON ledger_transfers (payout_id);
-- The reconciliation reads one day of payments.
CREATE INDEX ix_ledger_confirmed_at ON ledger_transfers (posted_at) WHERE kind = 'confirmed';

CREATE FUNCTION refuse_ledger_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger_transfers is append-only; post a new transfer instead';
END $$;

CREATE TRIGGER ledger_transfers_append_only
    BEFORE UPDATE OR DELETE ON ledger_transfers
    FOR EACH ROW EXECUTE FUNCTION refuse_ledger_change();

-- Credits minus debits. In flight is positive while payouts are open. The other two
-- show movement and not wealth, because nothing here ever deposits money.
CREATE VIEW ledger_balances AS
SELECT account, currency, sum(amount) AS balance
  FROM (SELECT credit_account AS account, currency, amount FROM ledger_transfers
        UNION ALL
        SELECT debit_account, currency, -amount FROM ledger_transfers) sides
 GROUP BY account, currency;

-- Payouts from before the ledger. What they did is known from where they ended up.
INSERT INTO ledger_transfers (payout_id, kind, debit_account, credit_account, amount, currency, posted_at)
SELECT id, 'accepted', 'client:funds', 'payouts:in_flight', amount, currency, created_at FROM payouts ORDER BY created_at;
INSERT INTO ledger_transfers (payout_id, kind, debit_account, credit_account, amount, currency, posted_at)
SELECT id, 'confirmed', 'payouts:in_flight', 'provider:account', amount, currency, updated_at
  FROM payouts WHERE status = 'CONFIRMED' ORDER BY updated_at;
INSERT INTO ledger_transfers (payout_id, kind, debit_account, credit_account, amount, currency, posted_at)
SELECT id, 'failed', 'payouts:in_flight', 'client:funds', amount, currency, updated_at
  FROM payouts WHERE status = 'FAILED' ORDER BY updated_at;

-- One row per day, replaced when the day is reconciled again.
CREATE TABLE reconciliations (
    day       date        PRIMARY KEY,
    ran_at    timestamptz NOT NULL,
    paid      integer     NOT NULL,
    confirmed integer     NOT NULL,
    findings  jsonb       NOT NULL
);
