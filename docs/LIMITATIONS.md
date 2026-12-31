# Scope and known limitations

Back to the [README](../README.md).

## Scope

What works today, and is covered by tests:

| Capability | State |
| --- | --- |
| `POST /payouts`, `GET /payouts/{id}` | Implemented |
| Bean Validation, including a real ISO 4217 currency check | Implemented |
| RFC 7807 problem responses on every failure path | Implemented |
| Flyway migration, PostgreSQL, `ddl-auto: validate` | Implemented |
| Idempotency by `Idempotency-Key` header, enforced by a partial unique index | Implemented |
| Correlation id: accepted, sanitised, persisted, echoed, put in the MDC | Implemented |
| `payout.requested` published on create, keyed by payout id, correlation id in a record header | Implemented |
| The worker consumes it with manual acknowledgement, and survives a poison payload | Implemented |
| An `Idempotency-Key` reused with a different body is `422`, not the first payout | Implemented |
| Atomic claim: one conditional `UPDATE`, so a redelivered event settles nothing twice | Implemented |
| Fenced transitions: every state change is guarded by the lock token its claim minted | Implemented |
| The lock is renewed immediately before settling, so a batch tail cannot go stale unnoticed | Implemented |
| Settlement through a gateway with a transient versus permanent error taxonomy | Implemented, **simulated** |
| Retry with a fixed backoff ladder and a bounded attempt budget | Implemented |
| Dead letter topic `payout.requested.dlt`, with the failure diagnosed in headers | Implemented |
| Claim scan: due retries, stale locks, and rows whose event was never published | Implemented |
| Metrics, one trace per payout across both services, and a dashboard; see [Observability](OBSERVABILITY.md) | Implemented |
| Integration tests against real PostgreSQL via Testcontainers, and against an embedded Kafka broker | Implemented |

What is **not** implemented yet:

| Missing | Where it stands |
| --- | --- |
| **Real settlement.** The gateway is simulated and moves no money | Not planned; this is a portfolio |
| Transactional outbox. A publish that fails leaves a `PENDING` row and no event | [Roadmap](ROADMAP.md), phase 6; the claim scan bounds it today |
| A consumer or replay tool for `payout.requested.dlt`. Records land there and nothing drains them | [Roadmap](ROADMAP.md), phase 5 |
| A written deployment design | [Roadmap](ROADMAP.md), phase 5 |

Other things this deliberately does not do:

- **It is not deployed anywhere.** The compose file is a laptop stack: one
  broker, one database, no TLS and default passwords.
- **There is no authentication.** Anyone who can reach the port can create a
  payout. A real payout API needs mTLS or OAuth2 at minimum.
- **No money moves.** Settlement is a simulated call with injectable failure
  modes, which is what makes the retry and dead letter paths demonstrable. A
  `CONFIRMED` payout in this repository means the pipeline believes it settled
  one, not that anybody was paid.
- **`POST /payouts` returning 201 does not mean the payout happened.** It means
  the request is durable and queued.

## Known limitations

Named here rather than discovered in review:

- **Random UUID primary keys.** `uuid_generate_v4` style keys are scattered
  across the B-tree, so inserts touch random pages and the index fragments. A
  time ordered key, UUIDv7 or ULID, would keep inserts appending. Worth changing
  under real write volume; not worth the extra dependency at this size.
- **`last_error` is capped at 2048 characters.** Enough for a message, not for a
  stack trace, and the worker truncates deliberately rather than letting a stack
  trace define the row size. The full trace goes to the log under the
  correlation id, where it can be read whole and expires on the log's retention.
- **Nothing consumes `payout.requested.dlt`.** Failures land there with the
  original event and a diagnosis in headers, and then they sit. A replay tool
  that puts a corrected payout back on `payout.requested` is the obvious next
  thing and is not written; today the topic is somewhere to look, not somewhere
  work gets done.
- **A dead letter that fails to publish is only a log line.** The row is marked
  `FAILED` first, on purpose, so a broker outage between the two costs the alert
  rather than leaving a stale lock that gets settled again. The same gap as the
  missing outbox, and bounded the same way: `GET /payouts/{id}` still tells the
  truth.
- **The claim scan is one instance's whole table.** `FOR UPDATE SKIP LOCKED`
  means several workers can sweep at once without fighting, but every one of
  them scans from the oldest row each interval. That is right at this size and
  wrong at a few million rows, where the scan wants to be keyset paginated or
  partitioned by worker.
- **No pagination or list endpoint.** `GET /payouts/{id}` only, because nothing
  in the pipeline needs a list yet.
- **Idempotency keys are never expired.** In production this table needs a
  retention policy, or it grows forever, and the fingerprint makes the question
  sharper rather than softer: a key that is kept forever means a body that can
  never be reused, and a key that is dropped means a replay that quietly creates
  a second payout. Which of the two, and after how long, is an open question
  here.
- **The local broker is one node with no replication.** The producer asks for
  `acks=all`, which on a single broker cluster means "one broker has it". That is
  not the durability the setting suggests. A real deployment runs three brokers
  with `min.insync.replicas=2`, and only then does `acks=all` mean what it reads
  like. The setting is here now because it is the one that has to be right before
  there is a cluster to make it true.
- **Topics are auto-created.** Convenient on a laptop, wrong in production, where
  a typo in a topic name should fail loudly instead of quietly creating a topic
  nobody consumes. Partition counts and retention belong in provisioning, not in
  a broker default.
- **A lost insert race logs at ERROR.** Hibernate's `SqlExceptionHelper` writes
  the constraint violation before Spring translates it and the service recovers,
  so a perfectly handled collision still looks alarming in the log. Turning that
  logger down would also hide real SQL failures, so it stays. Losing the race
  requires genuine concurrency on one key, so the noise is proportional to how
  often that actually happens.

