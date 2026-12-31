# CLAUDE.md

Guidance for Claude Code when working in this repository.

## Commit and PR conventions

Commits are authored as `Orlando Fernandes
<27815856+orlandol23@users.noreply.github.com>`, set by `env` in
`.claude/settings.json`. Confirm it landed with
`git log -1 --format='%an <%ae>'`; if another identity got in, amend with
`--reset-author` instead of leaving it in the history.

Nothing in a commit message or a pull request body may name the tool or the
session that wrote it: no `Co-Authored-By:` trailer, no `Claude-Session:`
trailer, no "Generated with/by Claude Code" footer, and no `claude.ai/code`
link. Describe the change, not how it was produced.

PR bodies may be written in Portuguese. They are read by the repository owner,
not by visitors browsing the code.

## Language

The README is the reference, and it is in English. So is everything else a
visitor reads on GitHub: documentation, code comments, test names, commit
messages and PR titles.

There is no locale bundle in this repository, so there is no product-content
exception.

## Layout

Maven multi-module, Java 21, Spring Boot 4.2.1:

| Module              | Responsibility                                          |
| ------------------- | ------------------------------------------------------- |
| `payout-contracts/` | Wire events and topic names. No logic, no framework.     |
| `payout-outbox/`    | The outbox table and the relay. Knows nothing of payouts. |
| `payout-api/`       | HTTP intake, idempotency, queues `payout.requested`.     |
| `payout-worker/`    | Consumes, claims, settles, retries, dead-letters.        |

`payout-contracts` stays free of framework code. It is the shared vocabulary
between the two services and nothing else, which is what lets them be deployed
and versioned separately.

## Commands

```bash
docker compose up -d --build --wait                       # the whole stack
./scripts/demo.sh                                         # asserts the README walk-through
./scripts/recovery-drill.sh                               # asserts the dead letter replay; restarts the worker
./scripts/failure-test.sh                                 # load, then kills everything; six minutes, own stack
./scripts/check-telemetry.sh                              # asserts traces and dashboard; stops Kafka briefly
docker compose up -d --wait postgres kafka kafka-ui       # infrastructure only
./mvnw -B test                         # 148 tests, no Docker needed
./mvnw -B verify                       # the above plus 72 Testcontainers ITs
./mvnw -pl payout-api spring-boot:run  # migrates the schema, then serves HTTP
```

`test` covers unit, web slice and embedded Kafka. The Kafka tests use the
in-process KRaft broker from `spring-kafka-test`, not Testcontainers, so they
need no Docker. `verify` adds the Testcontainers integration tests, which are
PostgreSQL only; with no Docker daemon they are skipped by `@EnabledIf` and the
failsafe output reports them per module (`Skipped: 9` for the outbox,
`Skipped: 22` for the API, `Skipped: 41` for the worker), never as one number. Seeing those means the
daemon is missing, not that the tests passed. CI runs on `ubuntu-latest`, which
ships the daemon, so they run for real there.

Keep the test counts in `README.md` and `docs/TESTING.md` in sync when tests are
added. The README stays under 150 lines: detail belongs in the document under
`docs/` that owns the subject, and the README links to it.

## Notes

- The worker claims a row with a conditional `UPDATE ... RETURNING` through
  `JdbcClient`, never through the API's JPA entity. Losing the race returns zero
  rows and the consumer exits clean, and that is precisely what makes a
  redelivered Kafka event a no-op. Do not collapse it into a read-then-write.
- Every transition out of a claim is fenced by the `lock_token` that claim
  minted, not by `status = 'PROCESSING'` alone. A row whose stale lock another
  worker reclaimed is still `PROCESSING`, so a status-only guard lets a
  superseded worker write over the current holder. The transitions return
  whether they applied and the processor says so out loud when one did not;
  neither the boolean nor the token is optional.
- `SettlementGateway` requires the provider to deduplicate on the payout id.
  That is where exactly-once actually lives: the worker can die between the
  provider taking the money and the row recording it, and the row is then
  reclaimed and settled again on purpose. Keep `SimulatedSettlementGateway`
  honouring it, or the simulation demonstrates the opposite of the README.
- `simulated_provider.calls` is the provider's side of the wall. The pipeline must never
  read it; only the failure test does, to compare.
- `docs/LOAD-AND-FAILURE.md` holds measured numbers with the machine they came from.
  Replace them with a new report, never by hand.
- Every statement that ends or restarts a payout also posts to `ledger_transfers`, in the
  same statement. A new transition needs its movement, and a new kind of movement needs
  a migration, because the allowed ones are a check constraint. See `docs/LEDGER.md`.
- The reconciliation reads the ledger and the provider and never the `payouts` table.
  That independence is its value.
- Timestamps in that SQL come from the injected `Clock`, never from `now()`, so
  the retry backoff stays testable.
- Nothing publishes to Kafka directly. A record goes through `Outbox.append`, in the
  transaction of the change it announces, and `append` throws without one. The
  relay marks rows one by one; never replace that with a cursor on the id, because
  ids do not become visible in order. See `docs/adr/0001-transactional-outbox.md`.
- A replay keeps the payout id. Never "fix" an exhausted payout with a new one: the
  provider may have paid it, and only the same id lets it say so.
- The files in `payout-contracts/src/test/resources/events/` are records as they were
  written. Do not edit them to make a test pass; see `docs/EVENTS.md`.
- `docs/FAILURES.md` links tests by method name, and other projects link to that page.
  Rename a test there and here in one change.
- The table is the source of truth; Kafka is a latency optimisation. The poller
  that sweeps due retries, stale locks and lost publishes is what makes that
  true. A change that assumes the event always arrives breaks the guarantee.
- Meter names and tags live in `PayoutMetrics` and nowhere else, and the dashboard
  in `observability/dashboards/` queries them by name. Rename both in one change;
  `check-telemetry.sh` fails when a panel has no data.
- `payouts.trace_parent` is how the claim scan continues a trace. A new way of
  claiming rows has to carry it, or its payouts drop out of the trace.
- `SettlementGateway`'s simulated implementation has deliberately documented
  failure modes: an amount ending in `.13` is transient, `.66` is permanent, `.77` is
  paid but answers with an error, and currency `XTS` is permanent. Reviewers use them to exercise every path with
  curl, so keep them working.
- An `Idempotency-Key` replayed with a different body is a 422, not a replay of
  the original. Rows written before migration V2 have a NULL fingerprint and
  still replay; that is documented rather than silently patched.

## Plans and audits

- The plan is `docs/ROADMAP.md`. Nothing in it is ticked by intention: a box
  closes in the PR that closes it, with the PR linked.
- `docs/AUDIT-2026-09.md` is the September 2026 security and architecture
  audit with the status of every finding. A status changes only in the PR that
  changes the code. Later reviews go in a new dated file, never merged into it.
