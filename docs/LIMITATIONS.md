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
| `payout.requested` committed with the payout and published by a relay, keyed by payout id, correlation id in a record header | Implemented |
| The worker consumes it with manual acknowledgement, and survives a poison payload | Implemented |
| An `Idempotency-Key` reused with a different body is `422`, not the first payout | Implemented |
| Atomic claim: one conditional `UPDATE`, so a redelivered event settles nothing twice | Implemented |
| Fenced transitions: every state change is guarded by the lock token its claim minted | Implemented |
| The lock is renewed immediately before settling, so a batch tail cannot go stale unnoticed | Implemented |
| Settlement through a gateway with a transient versus permanent error taxonomy | Implemented, **simulated** |
| Retry with a fixed backoff ladder and a bounded attempt budget | Implemented |
| Dead letter topic `payout.requested.dlt`, with the failure diagnosed in headers | Implemented |
| A deadline on the provider call, after which the outcome counts as unknown and is retried | Implemented |
| Replay of an exhausted payout, under the same id and with an audit row; see [Operations](OPERATIONS.md#putting-a-failed-payout-back) | Implemented |
| A shutdown that finishes the payout in hand and gives the rest back | Implemented |
| A versioned event with a tested compatibility rule; see [Events](EVENTS.md) | Implemented |
| Double-entry ledger, kept by database constraints, and a daily reconciliation with the provider; see [Ledger](LEDGER.md) | Implemented |
| Claim scan: due retries, stale locks, and rows whose event has not arrived | Implemented |
| Transactional outbox for the event and the dead letter; see [ADR 1](adr/0001-transactional-outbox.md) | Implemented |
| Metrics, one trace per payout across both services, and a dashboard; see [Observability](OBSERVABILITY.md) | Implemented |
| Integration tests against real PostgreSQL via Testcontainers, and against an embedded Kafka broker | Implemented |

What is **not** implemented yet:

| Missing | Where it stands |
| --- | --- |
| **Real settlement.** The gateway is simulated and moves no money | Not planned; this is a portfolio |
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
- **Replaying is one payout at a time.** After a long outage somebody has to loop over
  the list, which shows the latest hundred. A bulk replay is easy to write and easy to
  regret, so it waits for a need.
- **The replay endpoint trusts whoever reaches it.** `requestedBy` is what the caller
  typed, not who they are. It is an audit trail for people who are already allowed in.
- **The ledger has no opening balance and no accounts per client.** Nothing here deposits
  money and there are no clients to tell apart, so it proves that money moves correctly
  and not that a client has enough of it.
- **The outbox relay polls.** Two services asking once a second is nothing for
  PostgreSQL and is still work done to find nothing. At a volume where that shows,
  change data capture replaces the relay and reads the same table.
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

