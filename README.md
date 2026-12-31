# payout-platform

![CI](https://github.com/orlandol23/event-driven-payout-pipeline/actions/workflows/ci.yml/badge.svg)

An asynchronous payout pipeline in Java 21, Spring Boot, Kafka and PostgreSQL:
an HTTP edge that accepts payout requests, and a worker that settles each one
and can say exactly where its guarantee comes from and where it stops.

> **At-least-once delivery to the provider, exactly-once effect, provided the
> provider deduplicates on the payout id.** What that sentence costs, and what
> breaks it, is in [Architecture and guarantees](docs/ARCHITECTURE.md#what-exactly-once-actually-means-here).

This is a personal project. Settlement is simulated and **no money moves**.

## See it work

Docker is the only prerequisite:

```bash
docker compose up -d --build --wait
./scripts/demo.sh
```

The script sends real requests through the running stack and checks each answer:
a payout is accepted and settled, a replay creates nothing, a reused key is
refused, a rejected payout is dead lettered, and a transient failure is scheduled
to retry.

Then open [Grafana](http://localhost:3000) to watch the
pipeline and follow one payout as one trace, or [kafka-ui](http://localhost:8090)
to see the topics.

By hand:

```bash
curl -i -X POST http://localhost:8080/payouts \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 7f3e9c2a-5b1d-4e8f-9a6c-2d4b8e1f0a37' \
  -d '{"amount": 125.50, "currency": "BRL"}'

curl -s http://localhost:8080/payouts/<id from the response>
```

The amount decides what the simulated provider answers, so every path can be
reached from `curl`:

| Request | Provider answers | What the pipeline does |
| --- | --- | --- |
| amount ending in `.13` | transient failure | retried after 1, 5, then 30 minutes, then `FAILED` and dead lettered `exhausted` |
| amount ending in `.77` | paid, and the answer is lost | retried after 1 minute, recognised by the provider, `CONFIRMED` without a second payment |
| amount ending in `.66` | permanent rejection | `FAILED` and dead lettered `permanent`, with no retry |
| currency `XTS` | permanent rejection | the same, without picking a special amount |
| anything else | success | `CONFIRMED` |

## How it works

```
     client
       |
       | POST /payouts            GET /payouts/{id}
       v
+---------------+                              +-----------------+
|  payout-api   |  --- payout.requested --->   |  payout-worker  | --- payout.requested.dlt -->
|  Spring Boot  |  outbox relay, then Kafka    |   Spring Boot   |     permanent + exhausted
+---------------+                              +-----------------+
       |                                                |
       |  payout + event, one commit   claim, settle, retry, and scan
       |                                the table for what Kafka missed
       |                                                |
       +--------------->  PostgreSQL  <-----------------+
                       partial unique index
                         = idempotency
```

The table is the queue and the source of truth. Kafka makes it fast: turn the
broker off and every payout still settles, one scan interval later.

| Question | Answer |
| --- | --- |
| Two requests with one key at the same instant? | A partial unique index lets one insert win; the loser is handed the winner's payout |
| The same event delivered twice? | The claim is one conditional `UPDATE`. The second delivery matches no row |
| Two workers on one payout? | Every claim mints a lock token and every later write is guarded by it, so a superseded worker changes nothing |
| A worker dies holding a payout? | Its lock goes stale and the scan hands the row to another worker |
| The broker is down? | The API still answers 201. The event waits in an outbox committed with the payout, and the scan settles the row meanwhile |
| A provider that keeps failing? | A bounded attempt budget, then a dead letter that says why, and a replay that keeps the payout id |
| Everything worked and it is still wrong? | A double-entry ledger is reconciled with the provider every night |

Each of these, and every other failure this pipeline is known to have, is matched to
the test that proves it in [What happens when it breaks](docs/FAILURES.md).

It began as an asynchronous write queue I designed in TypeScript. Porting it to
Java is the argument: the pattern is a property of the design, not of the
runtime. The domain is payouts because a duplicated cache entry is an annoyance
and a duplicated payout is a refund request.

## Read further

| Document | What it answers |
| --- | --- |
| [Architecture and guarantees](docs/ARCHITECTURE.md) | The flow, what "exactly once" means here, the data model, why one repository |
| [Design decisions](docs/DESIGN.md) | The eight choices that matter and what was rejected for each, and [ADR 1](docs/adr/0001-transactional-outbox.md) on the outbox |
| [API reference](docs/API.md) | Requests, responses, the idempotency contract, every error type |
| [Running and operating it](docs/OPERATIONS.md) | Services on the host, watching failures happen, configuration |
| [What happens when it breaks](docs/FAILURES.md) | Every failure, the outcome, and its test |
| [The ledger](docs/LEDGER.md) | Where the money is, and the daily check against the provider |
| [Events](docs/EVENTS.md) | What is on each topic, and the rule for changing it |
| [Observability](docs/OBSERVABILITY.md) | The dashboard, one trace per payout, and what to look at first |
| [Testing](docs/TESTING.md) | What each layer of tests proves, and what it does not |
| [Scope and known limitations](docs/LIMITATIONS.md) | What is implemented, what is not, and what would break at scale |
| [Roadmap](docs/ROADMAP.md) and [audit](docs/AUDIT-2026-09.md) | What comes next, and the September 2026 review with the status of each finding |

## Development

```bash
./mvnw test      # 149 unit, web slice and embedded Kafka tests, no Docker needed
./mvnw verify    # the above, plus 72 integration tests against real PostgreSQL
```

CI runs `verify` and then the two commands at the top of this page, against the
images built from the same commit.

| | |
| --- | --- |
| Language and framework | Java 21, Spring Boot 4.2 |
| Persistence | PostgreSQL 16; JPA and Flyway in the API, `JdbcClient` in the worker |
| Messaging | Apache Kafka in KRaft mode, Spring for Apache Kafka |
| Observability | OpenTelemetry through Micrometer, with Grafana, Prometheus and Tempo in the compose stack |
| Tests | JUnit 5, Mockito, AssertJ, Testcontainers, embedded Kafka |

## Licence

MIT, see [LICENSE](LICENSE).
