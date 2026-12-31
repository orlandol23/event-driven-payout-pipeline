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
3. **What happens to the failures.** Today: they land on a dead-letter topic
   and sit there.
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

- [ ] Boot-time validation that `stale-lock > poll-batch-size × settlement
  timeout`, failing the start with a message that names the three values. Closes
  the open half of AUDIT H3.
- [ ] A replay tool for `payout.requested.dlt`: read a dead letter, show its
  diagnosis headers, and re-enqueue a corrected payout on `payout.requested`
  under a new idempotency key with a link to the original. Today the topic is
  somewhere to look, not somewhere work gets done.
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
- [ ] The outbox, or a documented decision not to have one. The README explains
  what its absence costs and why the poller bounds it; a reviewer will still
  ask. Either build it or turn the explanation into an ADR.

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

1. **The event has no schema version.** `PayoutRequested` carries no
   `schemaVersion`, and two services that deploy independently need one. The
   "independently deployable" claim in the README rests today on nothing but
   discipline. Phase 6 item: a version field (or a versioned topic name), and a
   written compatibility rule: consumers ignore unknown fields; producers never
   remove or retype a field without bumping the version; the contracts module
   carries a test that fails when a field is removed.
2. **Pin the poison-record behaviour.** `ErrorHandlingDeserializer` is
   configured, so a malformed record does not stall the partition. There is no
   test that says so. Add one: a record that is not JSON reaches the dead-letter
   topic with the diagnosis header, and the next record on the partition is
   consumed.
3. **Partitioning, stated.** Keyed by payout id gives per-payout ordering,
   which is all this pipeline needs. Say so in the README, with the partition
   count the compose file assumes and the note that a repartition changes
   nothing here because nothing depends on cross-payout order.
4. **Graceful shutdown.** A SIGTERM during `settle()` is a crash by another
   name. Confirm that the worker's shutdown waits for the in-flight payout
   (Spring's `spring.lifecycle.timeout-per-shutdown-phase`) and that the
   Kafka listener stops polling first, and pin it with a test or a documented
   manual check.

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
