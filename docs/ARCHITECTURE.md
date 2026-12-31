# Architecture and guarantees

How a payout moves through the system, what the pipeline promises, and where
each promise stops. Back to the [README](../README.md).

## The flow

```
     client
       |
       | POST /payouts            GET /payouts/{id}
       v
+---------------+                              +-----------------+
|  payout-api   |  --- payout.requested --->   |  payout-worker  | --- payout.requested.dlt -->
|  Spring Boot  |  Kafka, keyed by payout id   |   Spring Boot   |     permanent + exhausted
+---------------+                              +-----------------+
       |                                                |
       |  INSERT status=PENDING        claim, settle, retry, and scan
       |                                the table for what Kafka missed
       |                                                |
       +--------------->  PostgreSQL  <-----------------+
                       partial unique index
                         = idempotency
```

The flow:

1. `POST /payouts` validates the request and commits a `PENDING` row together with
   a `payout.requested` record in the outbox. The relay publishes it, keyed by
   payout id.
2. The worker consumes, claims the row atomically (one conditional `UPDATE`,
   which only a `PENDING` row that is due, or a `PROCESSING` row whose lock has
   gone stale, can match), settles it, and moves it to `CONFIRMED` or `FAILED`.
3. A transient failure (network, timeout, 5xx) is retried after 1, 5 then 30
   minutes until the attempt budget runs out. A permanent failure (validation,
   4xx) goes straight to the dead letter topic with no retry.
4. Redelivering the same event does no work twice.

All four are implemented. Step 2's settlement is a simulated provider with
injectable, deterministic failure modes, which is what makes steps 3 and 4
demonstrable from a `curl` command rather than merely described; see
[Settlement is simulated](#settlement-is-simulated). No money moves.

### The outbox, and why the claim scan is still here

A payout and the event that announces it are written in one transaction: the row
to `payouts`, the event to `outbox`. A relay reads that table and publishes. The
worker does the same with a payout it gives up on, so `FAILED` and its dead letter
are also one commit. Neither can exist without the other, whatever crashes.

`POST /payouts` therefore never talks to Kafka. With the broker down it answers
**201** exactly as fast, and that answer is truthful, because 201 has never meant
the money moved: it means the request is durable and queued, and the row *is* the
queue.

The outbox promises that an event is published, not that it is published soon.
The claim scan is what keeps a broker outage from becoming a payout outage: every
`payout.worker.poll-interval` the worker sweeps `payouts` for claimable rows,
whatever arrived over Kafka. Turn the broker off entirely and every payout still
settles, just later. The scan is also the only way to find a retry that came due
or a lock whose worker died, neither of which ever has an event.

[ADR 1](adr/0001-transactional-outbox.md) has the reasoning, including why an
earlier version of this document argued that an outbox was not needed, and what
that argument missed.

### Settlement is simulated

No money moves anywhere in this repository, and the interesting question is what
takes its place. A gateway that always succeeds would leave the retry policy,
the error taxonomy and the dead letter topic as prose. So the simulated provider
fails **deterministically, on the amount**, which is the one field a caller
controls freely and the API already validates:

| Request | Provider answers | What the pipeline does |
| --- | --- | --- |
| amount ending in `.13` | transient failure | retried after 1 min, 5 min, then 30 min, until the attempt budget runs out, then `FAILED` + dead letter `exhausted` |
| amount ending in `.77` | paid, and the answer is lost | retried after 1 minute, recognised by the provider, `CONFIRMED` without a second payment |
| amount ending in `.66` | permanent rejection | `FAILED` and dead lettered `permanent` immediately, with no retry |
| currency `XTS` | permanent rejection | the same, reachable without picking a special amount |
| anything else | success | `CONFIRMED` after `payout.worker.settlement.latency` |

`XTS` is the code ISO 4217 reserves for testing, so it passes the API's currency
validation and fails at settlement rather than at the edge. All five rows are
configurable under `payout.worker.settlement.*`, so none of this is baked in.

Deterministic rather than random on purpose. A gateway that fails one call in
ten produces a test suite that passes most of the time, which is worse than no
suite: nobody trusts it and everybody reruns it.

### What the worker guarantees, and what it does not

- **A redelivered event settles nothing twice.** The claim is one conditional
  `UPDATE`; the second delivery matches no row and stops.
- **A crash mid-settlement costs an attempt.** The attempt is counted when the
  row is claimed, not when a result comes back, so a worker that dies after
  calling a provider does not get the attempt back. That is the conservative
  direction: the alternative is retrying a payment that may already have gone
  through.
- **A crashed worker's payouts are not stranded.** A `PROCESSING` row whose lock
  is older than `payout.worker.stale-lock` is reclaimed by the scan.
- **Failure is bounded.** Transient failures get `payout.worker.max-attempts`
  attempts; permanent ones get one. Everything that will never settle ends on
  `payout.requested.dlt` with `X-Failure-Kind` saying which of the two it was.
- **A dead letter can be put back.** An exhausted payout is replayed under the same id,
  so a provider that had paid it says so instead of paying again.
- **A state change and its money move together.** Confirming or failing a payout posts
  to the ledger in the same SQL statement.
- **A dead letter is never lost.** It is committed with the failure it announces
  and published when the broker can take it. It may be published twice, so a
  consumer deduplicates on the key.

## What "exactly once" actually means here

Worth stating precisely, because the phrase is usually sold without its
conditions and this pipeline exists to demonstrate the conditions.

**What the pipeline guarantees on its own.** A payout is settled at most once
per claim. Two workers handed the same event both run the conditional `UPDATE`;
the database serialises them and the loser updates zero rows. Every state
change afterwards is guarded by the `lock_token` that claim minted, so a worker
whose lock was reclaimed while it was working updates nothing instead of writing
over the worker that holds the row now. Immediately before the provider is
called, the lock is renewed: a renewal that updates nothing is this worker being
told the row is no longer its own while that still costs nothing.

**What it cannot guarantee, and no amount of care upstream would.** The worker
can die in the window between the provider accepting the money and the row
recording that it did. The row is then `PROCESSING` with a lock nobody will
release, the stale-lock timeout expires, another worker claims it, and the
provider is called a second time. That is deliberate. The alternative is to drop
payouts whose outcome is merely unknown, and for money, retrying an unknown is
the safer direction.

**So the second call has to be harmless, and that is the provider's job.**
`SettlementInstruction` carries the payout id as the idempotency key, and
`SettlementGateway` documents deduplicating on it as part of the contract rather
than as a suggestion. `SimulatedSettlementGateway` honours it, so the simulation
demonstrates the guarantee instead of quietly contradicting it.

The simulated provider keeps its own books, one row per call, in the schema
`simulated_provider`. Nothing in the pipeline reads them. They are what makes the
promise checkable: `.77` pays and drops the connection, and the books show one payment
and one repeated call. [Load and failure](LOAD-AND-FAILURE.md) compares both sides after
killing everything.

**An answer that never comes is the same unknown.** The provider has
`payout.worker.settlement-timeout` to respond. After that the worker does not know
whether the money moved, so it does what it does after a crash: ask again later,
under the same id. The deadline is also what makes the lock arithmetic checkable, and
the worker refuses to start if a slow batch could outlive its locks.

[What happens when it breaks](FAILURES.md) lists every failure with the test that
proves the outcome.

## Data model

```sql
CREATE TABLE payouts (
    id                      uuid           PRIMARY KEY,
    idempotency_key         varchar(128),
    idempotency_fingerprint varchar(64),           -- V2: SHA-256 of the canonical request
    amount                  numeric(19,4)  NOT NULL,
    currency                varchar(3)     NOT NULL,
    status                  varchar(16)    NOT NULL,   -- PENDING | PROCESSING | CONFIRMED | FAILED
    correlation_id          varchar(64)    NOT NULL,
    attempts                integer        NOT NULL DEFAULT 0,
    last_error              varchar(2048),
    next_attempt_at         timestamptz,           -- V2: when a retry is due. NULL = now
    locked_at               timestamptz,           -- V2: who holds the row. NULL = nobody
    lock_token              uuid,                  -- V3: which claim holds it, fencing every write
    trace_parent            varchar(55),           -- V4: the trace of the request that created it
    failure_kind            varchar(16),           -- V6: permanent | exhausted, only when FAILED
    created_at              timestamptz    NOT NULL,
    updated_at              timestamptz    NOT NULL,

    -- V2: a lock only means something on a row being processed
    CONSTRAINT ck_payouts_locked_only_while_processing
        CHECK (locked_at IS NULL OR status = 'PROCESSING')
);

CREATE UNIQUE INDEX ux_payouts_idempotency_key
    ON payouts (idempotency_key) WHERE idempotency_key IS NOT NULL;

-- V2: the claim scan reads this in order and stops at the batch limit
CREATE INDEX ix_payouts_claimable
    ON payouts (created_at) WHERE status IN ('PENDING', 'PROCESSING');
```

Three more tables hang off it: `outbox`, `payout_replays` and `ledger_transfers`, which
is described in [The ledger](LEDGER.md).

This table is also the work queue, and the claim is the whole concurrency
design:

```sql
UPDATE payouts
   SET status = 'PROCESSING', attempts = attempts + 1, locked_at = ?, lock_token = ?, updated_at = ?
 WHERE id = ?
   AND (    (status = 'PENDING' AND (next_attempt_at IS NULL OR next_attempt_at <= ?))
         OR (status = 'PROCESSING' AND locked_at < ?) )   -- the stale lock arm
RETURNING id, lock_token, amount, currency, correlation_id, attempts, created_at, trace_parent;
```

Two workers handed the same event both run it; PostgreSQL serialises them and
the loser updates zero rows, gets an empty result and stops. No lock is held
across the settlement call, so nothing can time out mid-payment, and a
redelivered Kafka event is a no op instead of a second payment. `RETURNING`
makes the claim and the read one round trip, which closes the window in which
the row could change between taking it and looking at it.

V2 replaced V1's `ix_payouts_unsettled`, which led on `status`. The scan wants
the oldest claimable row across *both* claimable statuses, and a leading status
column made that a sort. `created_at` alone, with the statuses in the predicate,
makes it an ordered index scan.

## Layout

```
payout-platform/
├── pom.xml                  aggregator: Spring Boot BOM, build plugins
├── Dockerfile               one build, one image per service
├── docker-compose.yml       PostgreSQL, Kafka, kafka-ui, the API and the worker
├── scripts/                 the walk-through, the recovery drill and the failure test; CI runs them
├── load/                    the k6 client of the failure test
├── observability/           the Grafana dashboard, loaded at startup
├── docs/                    everything the README links to
├── payout-contracts/        the wire contract, and nothing else
│   └── src/main/java/io/github/orlandol23/payout/contracts/
│       ├── PayoutRequested  the event record, on both topics
│       └── PayoutTopics     payout.requested and payout.requested.dlt
├── payout-outbox/           the outbox table and the relay that publishes from it
├── payout-api/              HTTP edge
│   └── src/main/java/io/github/orlandol23/payout/api/
│       ├── config/          Clock bean
│       ├── correlation/     correlation id filter and provider
│       ├── error/           RFC 7807 handler and problem types
│       ├── payout/          entity, repository, service, idempotency fingerprint
│       │   └── events/      the payout.requested record
│       └── validation/      ISO 4217 constraint
└── payout-worker/           consumer and settler
    └── src/main/java/io/github/orlandol23/payout/worker/
        ├── config/          Clock bean, payout.worker.* settings
        ├── correlation/     correlation id read off the record header
        ├── payout/          the listener, the claim statements, the processor,
        │                    the backoff ladder, the claim scan, the dead letter
        ├── recovery/        the dead letter list and the replay
        ├── reconciliation/  the ledger against the provider, daily
        └── settlement/      the gateway, its deadline, the simulated provider, the taxonomy
```

### Why one repository and not two

Two Spring Boot services could live in two repositories, and in a company with
two teams and independent release trains they probably should: separate
repositories keep deploy cadences from being coupled to each other.

Here they are one Maven multi module build, for reasons specific to this being a
portfolio and not a product:

- A reviewer clones one thing and sees the whole system. Two repositories make
  them find the second half and join it up mentally.
- The producer and the consumer share a wire contract. In one build that is the
  `payout-contracts` module and the compiler catches drift: rename a field on
  `PayoutRequested` and both services fail to compile in the same build. Across
  two repositories it needs a published artifact, or it gets copy pasted and
  drifts until a consumer silently reads null.
- One CI pipeline, one compose file, one README.

The cost is real and worth naming: a shared module invites the coupling that
microservices exist to avoid. The mitigation is a rule, that `payout-contracts`
holds the event records and the topic names and nothing else. No business logic,
no JPA entities, no Spring. It has no compile scope dependencies at all, which is
the cheapest way to keep it that way: anything worth putting there needs no
library, and anything that needs a library does not belong there.

The rule has already been paid for once. The worker needs the same correlation id
validation the API has, and it got its own copy rather than a shared one, because
two constants and a regular expression are not a wire contract.

### Why the two services share a database

Normally an anti pattern. Here it is the mechanism. The queue is a table, and the
claim is a conditional update against it, so both services need it by
construction. Splitting them would mean the API calls the worker to enqueue,
which reintroduces exactly the synchronous coupling the design removes.

The boundary is kept narrow instead: the worker touches `payouts` through a
handful of hand written statements and never through the API's JPA entity, which is
enforced by there being no JPA on its classpath.

