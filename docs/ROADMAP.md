# Roadmap

What this pipeline is, what would make it a reference for the pattern it
demonstrates rather than a demonstration of it, and in what order. Written
2026-09-07 from the README's "Known limitations", the audit in
[`AUDIT-2026-09.md`](AUDIT-2026-09.md), and the owner's decisions.

Nothing here is described as done until the PR that did it is linked.

The project was first built against a five-day plan. Days 1 to 3 are done: the
API, the schema and idempotency (PR #2), Kafka in both directions, and the claim,
retries and dead letter path (PR #4). Days 4 and 5 became the phases below, with
one change: the language model endpoint planned for day 4 was dropped, because it
would have shown nothing about a payout queue.

## Where it stands (2026-09-07)

Three Maven modules, Java 21, Spring Boot 3.5. An HTTP intake with RFC 7807
errors and body-fingerprinted idempotency, a Kafka producer and consumer keyed
by payout id, a worker that claims rows with a conditional `UPDATE ...
RETURNING`, fences every later transition on a lock token, retries with a
taxonomy and backoff, and dead-letters what it gives up on. A poller that makes
the table, not Kafka, the source of truth. 121 unit and slice tests without
Docker; 36 Testcontainers integration tests with it. CI runs `mvn verify` with
the daemon present.

The guarantee is stated honestly since PR #6: at-least-once delivery to the
provider, exactly-once effect provided the provider deduplicates on the payout
id. That sentence is the product.

## What separates a demonstration from a reference

A reviewer who opens a payout pipeline looks for, in order:

1. **Can it lose money, and can it pay twice.** Fenced now; the remaining risk
   is configuration that describes an impossible lock window.
2. **Can I see what it is doing.** Metrics, one trace per payout and a dashboard;
   see [Observability](OBSERVABILITY.md).
3. **What happens to the failures.** An exhausted payout can be replayed; see
   [Operations](OPERATIONS.md#putting-a-failed-payout-back).
4. **Can it be run by someone who is not the author.** Images for both services
   and one command that starts everything; no deployment design yet.
5. **Who is allowed to call it.** Today: anyone; authentication is out of scope
   and said so.

## Platform

- [x] Spring Boot 4.2, Jackson 3, Kafka clients and broker 4.4, Testcontainers 2.
  The 3.5 line this was built on left open source support on 30 June 2026; 4.2 is
  supported until 31 December 2027 ([release dates](https://endoflife.date/spring-boot)).

## Phase 4: observability (originally day 4)

- [x] Health groups. Readiness checks the database and deliberately not the
  broker, because neither service needs it to do its job.
- [x] The age of the oldest payout that is due, as a gauge rather than a health
  indicator: restarting a worker does not fix a backlog, so a probe should not
  act on it.
- [x] Counters and timers: claims by source, outcomes, lost locks, settlements
  that could not be recorded, provider latency, time from request to
  confirmation, events and dead letters refused by the broker.
- [x] A Grafana dashboard in `observability/dashboards/`, loaded by the compose
  stack. Metrics are pushed over OTLP rather than scraped, so a new worker needs
  no service discovery.
- [x] JSON logs with the correlation id, trace id and payout id as fields, by
  setting `PAYOUT_LOG_FORMAT`.
- [x] One OpenTelemetry trace per payout across intake, Kafka, worker and
  gateway, including payouts the claim scan finds with no Kafka record.

**DoD:** a lost lock, a stuck payout and a broker outage are each visible on
the dashboard within one scrape interval, without reading logs.

## Phase 5: operations

- [x] Boot-time validation that `stale-lock > poll-batch-size × settlement
  timeout`, failing the start with a message that names the three values. Closes
  the open half of AUDIT H3.
- [x] A deadline on the provider call, which the validation above depends on.
- [x] A replay for payouts that ran out of attempts, with an audit row. The first
  version of this item said "under a new idempotency key". That was wrong: an
  unavailable provider may have paid, and a new payout would be a second payment. The
  replay keeps the id, and reads the row rather than the topic.
- [x] A shutdown that finishes the payout in hand and releases the rest.
- [x] A test for a crash at every step, and [one page](FAILURES.md) that maps each
  failure to its test.
- [ ] Idempotency key retention: a documented policy (how long a key is kept,
  what a replay after expiry does) and the job that enforces it. The README
  names this as an open question; it needs an answer before real volume.
- [ ] Rate limit and body-size limit on `POST /payouts`.
- [ ] Deployment design (originally day 5): one document describing a
  three-broker Kafka with `min.insync.replicas=2` so `acks=all` means what it
  reads like, provisioned topics with partition counts and retention (no
  auto-create), a managed PostgreSQL with the migration order for V2-style
  changes (`NOT VALID`, `CONCURRENTLY`), and how the API and the worker scale
  independently.

- [x] An event version, a compatibility rule and a test that enforces it; see
  [Events](EVENTS.md).

**DoD:** a new operator can deploy from the document, and a dead letter can be
replayed without touching the database by hand.

## Phase 6: hardening the edges

- [ ] `Idempotency-Key` charset validated with the same regex discipline as
  `CorrelationId`, and never logged raw.
- [ ] Structural test on the idempotency fingerprint: fails when
  `PayoutRequested` gains a field the fingerprint does not cover.
- [ ] `handleTypeMismatch` stops reflecting the raw path value.
- [ ] `maven-wrapper.properties` with `distributionSha256Sum`.
- [ ] Time-ordered primary keys (UUIDv7) if write volume ever makes the B-tree
  fragmentation the README describes measurable. Not before.
- [x] The outbox, for the event and for the dead letter. The decision, and what the
  earlier argument against it missed, is
  [ADR 1](adr/0001-transactional-outbox.md).

## Load, failure and money

- [x] A provider that remembers across restarts, so that "paid once" can be checked.
- [x] A test that kills workers, broker, API and database under load and counts what was
  lost: [Load and failure](LOAD-AND-FAILURE.md).
- [x] A double-entry ledger kept by the database, and a daily reconciliation with the
  provider: [The ledger](LEDGER.md).

## Phase 7: a caller

- [ ] Authentication on the intake (API keys per caller is enough), and with
  it the idempotency key scoped by caller, which is the fix the audit deferred
  because there was no caller to scope by.
- [ ] `GET /payouts` list endpoint with keyset pagination, scoped to the caller.

## Out of scope, on purpose

A real settlement provider (the simulated gateway's documented failure modes are
what let reviewers exercise every path), multi-currency conversion, a UI. The
project is about the queue, and its value is that the queue's guarantee is
stated precisely and proven by tests that fail without the fix.

## Principles

1. Nothing ticked by intention. A box closes in the PR that closes it.
2. The table is the source of truth; Kafka is a latency optimisation. Any
   change that assumes the event always arrives breaks the guarantee.
3. Every guarantee in the README has a test that fails without the code that
   provides it.
4. Failure modes are documented before a reviewer discovers them.

## Second review, 2026-09-07: beyond the audit

All four are done; what each asked for is where the link points.

1. **A schema version on the event,** with a written rule and a test that fails when a
   field is removed: [Changing the event](EVENTS.md#changing-the-event).
2. **The poison record, pinned.** `PayoutRequestedListenerTest.aPoisonRecordDoesNotStopTheContainer`.
   It is logged and skipped rather than dead lettered, because it names no payout: the
   row it was meant to announce is still in the table, and the scan finds it.
3. **Partitioning, stated:** [Partitions and order](EVENTS.md#partitions-and-order).
4. **Graceful shutdown,** which turned out to need three settings and some code:
   [A process is stopped politely](FAILURES.md#a-process-is-stopped-politely).

### Repository hygiene (shared by all six repositories)

- **Dependency update automation.** None of the six repositories has Dependabot
  or Renovate. Add `.github/dependabot.yml` with weekly, grouped updates for
  Maven and for `github-actions`, and daily security updates.
- **Responsible disclosure.** No repository has a `SECURITY.md`. Enable GitHub
  private vulnerability reporting (Settings > Security > "Private vulnerability
  reporting") and add a `SECURITY.md` that points to it, so a report never has
  to be a public issue. Do not put a personal email address in the file.
- **Branch protection on the default branch.** Require the CI checks to pass
  before merge; forbid force-push and deletion. An owner setting; costs nothing
  and is the first thing a reviewer checks after the README.
