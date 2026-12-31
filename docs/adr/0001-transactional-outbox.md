# 1. A transactional outbox, relayed by polling

Accepted, December 2026.

## Context

Two places changed a row and then told Kafka about it, as two separate commits:

- the API inserted a payout, then published `payout.requested`
- the worker marked a payout `FAILED`, then published `payout.requested.dlt`

A crash or a broker outage between the two loses the message. This repository
used to argue that an outbox was not needed, and for the first case the argument
holds: the claim scan reads the table, so a lost event delays a payout and never
loses it.

**The second case was the one that argument missed.** Nothing ever looks at a
`FAILED` row again. A dead letter lost there was an alert that nobody would know
to miss, on a payout somebody is owed.

## Decision

Write the record to an `outbox` table in the same transaction as the change it
announces, and let a relay publish it.

- **Both services write and both relay.** The table does not record who wrote a
  row, so either service can drain what the other left behind.
- **`FOR UPDATE SKIP LOCKED`** hands each relay its own batch, so any number run.
- **Rows are marked one by one**, never tracked by "the last id seen". Ids are
  assigned at insert and transactions commit in another order, so a cursor would
  step over a row that became visible late and never return to it.
- **Published, then marked.** A crash in between publishes twice. The worker's
  claim already makes a second `payout.requested` a no-op, and a consumer of the
  dead letter topic can deduplicate on the key.
- **A commit wakes the relay**, so the usual delay is not the poll interval.
- **Writing outside a transaction throws.** It would commit the record on its
  own, which passes every test and loses the guarantee.

## What it costs

- One more insert per payout, and an update when the record is published.
- The relay holds a transaction, and one connection, while the broker answers.
  The producer timeouts bound that at about fifteen seconds.
- No ordering between batches when several relays run. Nothing here needs it: the
  event only names a payout, and everything the worker acts on is read from the
  row.
- The claim scan stays. The outbox promises that an event arrives, not that it
  arrives soon, and retries and stale locks never had an event at all.

## Rejected

| Option | Why not |
| --- | --- |
| Keep relying on the claim scan | Does not cover the dead letter, as above |
| Have the scan look for `FAILED` rows with no dead letter | It needs a "was it published" flag on the payout, which is an outbox with one topic and no room for a second |
| Kafka transactions | They make several Kafka writes atomic with each other, not with PostgreSQL |
| Change data capture with Debezium | The better answer at high volume, because it does not poll and keeps commit order. It also adds Kafka Connect, a replication slot and its monitoring to a system with two services |
| Spring Modulith's event publication registry | [Its documentation](https://docs.spring.io/spring-modulith/reference/events.html) says that its own externalisation lacks features expected of an outbox, and points to dedicated libraries |
| An outbox library | A fair choice for a product. Here the hundred lines that matter are the subject of the repository |

## When to revisit

When the relay's polling shows up in the database's load, or when a second
consumer needs events in commit order. Both point to change data capture, and the
table is already the shape Debezium reads.

## Proof

| Claim | Test |
| --- | --- |
| No payout without its event | `PayoutApiIT.noPayoutWithoutItsEvent` |
| No `FAILED` without its dead letter | `PayoutWorkerIT.noFailureWithoutItsDeadLetter` |
| A rollback takes the record with it | `OutboxRelayIT.aRollbackTakesTheRecordWithIt` |
| A broker outage loses nothing | `OutboxRelayIT.aRefusedRecordStaysQueued` |
| A crash repeats and never loses | `OutboxRelayIT.aCrashBeforeMarkingRepeatsRatherThanLoses` |
| Two relays never publish one record twice | `OutboxRelayIT.concurrentRelaysDivideTheWork` |
