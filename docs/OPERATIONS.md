# Running and operating it

Back to the [README](../README.md).

## Everything in containers

```bash
docker compose up -d --build --wait
./scripts/demo.sh
```

Docker is the only prerequisite. `--wait` returns when every container reports
healthy, so the demo never races the first migration. The images are built from
source by the `Dockerfile`: one Maven build shared by both services, then one
JRE-only image each, running as a user that is not root.

| Service | Address | Notes |
| --- | --- | --- |
| API | `http://localhost:8080` | migrates the schema on start |
| Worker | `docker compose port payout-worker 8081` | health only, no business traffic; the port is ephemeral so the worker can be scaled |
| kafka-ui | `http://localhost:8090` | topics, partitions, consumer group lag |
| PostgreSQL | `localhost:5432` | user, password and database are all `payout` |
| Kafka | `localhost:9092` | `kafka:19092` from inside the compose network |

Every port is bound to `127.0.0.1`. There is no authentication and the passwords
are defaults, so nothing here should be reachable from another machine.

`docker compose up -d --scale payout-worker=3` runs three workers against the same
table and topic.

`docker compose down` stops it; add `-v` to drop the database too.

## The services on the host, for development

Needs a JDK 21. Start the infrastructure only, then run each service from Maven:

```bash
docker compose up -d --wait postgres kafka kafka-ui
./mvnw -pl payout-api -am install -DskipTests   # once, so the contracts jar resolves
./mvnw -pl payout-api spring-boot:run           # migrates the schema, then serves HTTP
./mvnw -pl payout-worker spring-boot:run        # in a second shell, once the API is up
```

**The API migrates the schema; the worker never does.** Flyway runs on the API's
first start and Hibernate refuses to boot if the entities and the migration
disagree, so a worker started against an unmigrated database simply fails its
statements until the API has been up. In compose the worker waits for the API to
be healthy for exactly that reason. The broker auto-creates `payout.requested`
and `payout.requested.dlt` on the first publish.

The API starts and serves requests whether or not the broker is up. Without one,
`POST /payouts` still answers 201 and the event waits in the outbox; see
[The outbox](ARCHITECTURE.md#the-outbox-and-why-the-claim-scan-is-still-here).

## Walking through it by hand

Create a payout:

The `Idempotency-Key` is the caller's secret. Anyone who knows it and the body
can read the payout back, and a different body confirms the key exists (422).
Use an unguessable value, a UUID as below, never an order number: there is no
authentication on this intake, so the key is the only thing standing between a
payout and a stranger.

```bash
curl -i -X POST http://localhost:8080/payouts \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 7f3e9c2a-5b1d-4e8f-9a6c-2d4b8e1f0a37' \
  -H 'X-Correlation-Id: demo-trace-1' \
  -d '{"amount": 125.50, "currency": "BRL"}'
```

```
HTTP/1.1 201 Created
Location: /payouts/9f1c...e3
X-Correlation-Id: demo-trace-1

{"id":"9f1c...e3","amount":125.5000,"currency":"BRL","status":"PENDING",
 "correlationId":"demo-trace-1","attempts":0,"lastError":null,"nextAttemptAt":null,
 "createdAt":"2026-07-27T10:15:30Z","updatedAt":"2026-07-27T10:15:30Z"}
```

The worker picks it up a moment later, under the correlation id the request came
in with, and `GET /payouts/9f1c...e3` is `CONFIRMED` by the time you can type it:

```
2026-07-27T10:15:30.412Z INFO  [demo-trace-1] i.g.o.p.w.p.PayoutRequestedListener
  - Received payout.requested for payout 9f1c...e3
2026-07-27T10:15:30.418Z INFO  [demo-trace-1] i.g.o.p.w.p.PayoutProcessor
  - Settling payout 9f1c...e3 for 125.5000 BRL, attempt 1 of 5
2026-07-27T10:15:30.630Z INFO  [demo-trace-1] i.g.o.p.w.p.PayoutProcessor
  - Confirmed payout 9f1c...e3 on attempt 1
```

Run the exact same command again. You get **200 OK**, the same `id`, there is
still only one row, and the worker settles nothing: a replay publishes no second
event, and even if one arrived the claim would find a `CONFIRMED` row and stop.
That is the whole thesis in one retry.

Reuse that key with a **different** body and you get **422**, not the first
payout:

```bash
curl -i -X POST http://localhost:8080/payouts \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 7f3e9c2a-5b1d-4e8f-9a6c-2d4b8e1f0a37' \
  -d '{"amount": 999.99, "currency": "BRL"}'
```

## Watching a payout fail

A transient failure, retried on the backoff ladder. Ends in `.13`:

```bash
curl -s -X POST http://localhost:8080/payouts \
  -H 'Content-Type: application/json' \
  -H 'X-Correlation-Id: demo-transient' \
  -d '{"amount": 42.13, "currency": "USD"}'
```

```
WARN  [demo-transient] i.g.o.p.w.p.PayoutProcessor - Payout 3b0a...91 failed
  transiently on attempt 1 of 5, next attempt at 2026-07-27T10:16:30Z:
  SettlementUnavailableException: Settlement provider is unavailable, try again later (simulated for .13)
```

`GET /payouts/3b0a...91` now shows `PENDING`, `attempts: 1` and a
`nextAttemptAt` a minute out. The claim scan picks it up when it comes due,
tries again, and after the fifth attempt the payout is `FAILED` and a record
lands on `payout.requested.dlt` with `X-Failure-Kind: exhausted`. On the default
ladder that is 1 + 5 + 30 + 30 minutes of waiting. To see it in seconds, start the
worker with a shorter one:

```bash
PAYOUT_WORKER_BACKOFF=2s PAYOUT_WORKER_POLL_INTERVAL=1s docker compose up -d --wait payout-worker
```

A permanent failure, dead lettered on the first attempt. Ends in `.66`:

```bash
curl -s -X POST http://localhost:8080/payouts \
  -H 'Content-Type: application/json' \
  -H 'X-Correlation-Id: demo-permanent' \
  -d '{"amount": 42.66, "currency": "USD"}'
```

```
WARN  [demo-permanent] i.g.o.p.w.p.PayoutProcessor - Payout 7c41...02 failed
  permanently on attempt 1: SettlementRejectedException: Settlement was rejected
  by the provider (simulated for .66)
WARN  [demo-permanent] i.g.o.p.w.p.PayoutDeadLetterPublisher - Dead lettered
  payout 7c41...02 to payout.requested.dlt after 1 attempt(s)
```

`http://localhost:8090` shows the record on `payout.requested.dlt`: the original
event as the body, and `X-Failure-Kind: permanent` with `X-Failure-Reason`,
`X-Attempts` and `X-Correlation-Id` beside it.

## Putting a failed payout back

`./scripts/recovery-drill.sh` runs this whole section against the compose stack.

A payout that ran out of attempts failed because the provider was unavailable, so
once the provider is back it is worth asking again. The worker lists the failures
and takes one back on its management port, which compose publishes on an ephemeral
port:

```bash
WORKER=http://$(docker compose port payout-worker 8081)

curl -s $WORKER/actuator/deadletters

curl -s -X POST $WORKER/actuator/deadletters/3b0a...91 \
  -H 'Content-Type: application/json' \
  -d '{"requestedBy": "ana", "reason": "provider is back"}'
```

| Answer | Meaning |
| --- | --- |
| 200 `queued` | `PENDING` again, attempts back to zero, and an event on its way |
| 400 | `requestedBy` and `reason` are both required |
| 404 `not_found` | no such payout |
| 409 `not_failed` | it is settled, in progress, or somebody replayed it first |
| 409 `not_retryable` | the provider rejected it; correct it and create a new payout |

**The payout keeps its id.** Unavailable is not the same as unpaid: the provider may
have moved the money and failed to say so. Under the same id it recognises the
payout and pays nothing; under a new one it would pay again. Never "fix" an
exhausted payout by creating another.

Who asked, why, and what the payout looked like before are kept in
`payout_replays`.

This endpoint has no authentication, like everything else here. Its port must not
be reachable by anyone who should not be moving payouts.

## Reconciling

Every night the ledger is compared with what the provider paid.
[The ledger and the reconciliation](LEDGER.md#the-reconciliation) says what each finding
means and what to do about it.

## Stopping and deploying

`docker compose stop payout-worker` lets the worker finish the payout it is
settling and give back the ones it has not started. See
[A process is stopped politely](FAILURES.md#a-process-is-stopped-politely). Whatever
runs it in production has to wait longer than the worker's own 30 seconds before
killing it, which on Kubernetes is `terminationGracePeriodSeconds: 40`.

## Working without the broker

To watch the claim scan instead of the Kafka path, stop the broker
(`docker compose stop kafka`) and create a payout. The API still answers 201,
the worker settles the payout within one `PAYOUT_WORKER_POLL_INTERVAL` because it
reads the table, and the event waits in `outbox`. Start the broker again and it is
published within a second or two, and the worker finds nothing left to claim.

## Outbox configuration

Both services read these, and both relay.

| Property | Env | Default | What it decides |
| --- | --- | --- | --- |
| `payout.outbox.relay-enabled` | `PAYOUT_OUTBOX_RELAY_ENABLED` | `true` | Whether this process publishes from the table |
| `payout.outbox.poll-interval` | `PAYOUT_OUTBOX_POLL_INTERVAL` | `1s` | The wait when no local commit wakes the relay, a dead broker included |
| `payout.outbox.batch-size` | `PAYOUT_OUTBOX_BATCH_SIZE` | `100` | Records published per transaction |
| `payout.outbox.retention` | `PAYOUT_OUTBOX_RETENTION` | `7d` | How long a published record is kept |

## Worker configuration

Every value has a local default, is bound to a typed record at startup, and is
overridable by environment variable. All of them are in `.env.example`.

| Property | Env | Default | What it decides |
| --- | --- | --- | --- |
| `payout.worker.max-attempts` | `PAYOUT_WORKER_MAX_ATTEMPTS` | `5` | Attempts before a payout is failed and dead lettered |
| `payout.worker.stale-lock` | `PAYOUT_WORKER_STALE_LOCK` | `5m` | How long a claimed row may stay locked before another worker may take it |
| `payout.worker.settlement-timeout` | `PAYOUT_WORKER_SETTLEMENT_TIMEOUT` | `5s` | How long the provider gets to answer. Times the batch size, it must be shorter than `stale-lock` |
| `payout.worker.backoff` | `PAYOUT_WORKER_BACKOFF` | `1m,5m,30m` | The wait after each failed attempt; the last one repeats |
| `payout.worker.poll-interval` | `PAYOUT_WORKER_POLL_INTERVAL` | `15s` | How often the claim scan runs |
| `payout.worker.poll-batch-size` | `PAYOUT_WORKER_POLL_BATCH_SIZE` | `50` | Rows one scan claims |
| `payout.worker.poll-enabled` | `PAYOUT_WORKER_POLL_ENABLED` | `true` | Whether the scan exists at all |
| `spring.kafka.listener.concurrency` | `PAYOUT_WORKER_CONCURRENCY` | `3` | Payouts one worker settles at once from Kafka; more than there are partitions is idle threads |
| `spring.kafka.consumer.max-poll-records` | `PAYOUT_WORKER_MAX_POLL_RECORDS` | `50` | Records one poll returns; times the settlement timeout, it must be shorter than five minutes |
| `payout.worker.reconciliation-cron` | `PAYOUT_WORKER_RECONCILIATION_CRON` | `0 0 2 * * *` | When yesterday is reconciled, in UTC; `-` is never |
| `payout.worker.settlement.*` | `PAYOUT_WORKER_SETTLEMENT_*` | see above | Latency and the simulated failure triggers |

The worker reads the same `PAYOUT_DB_*` variables as the API. It has no Flyway
and no JPA: the API migrates, the worker claims.

