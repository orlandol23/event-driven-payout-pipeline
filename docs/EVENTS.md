# Events

What is on each topic, and the rule for changing it. Back to the
[README](../README.md).

## Topics

| Topic | Written by | Read by | Says |
| --- | --- | --- | --- |
| `payout.requested` | the API on a new payout; the worker on a replay | the worker | this payout is ready to be claimed |
| `payout.requested.dlt` | the worker | nobody in this repository | the pipeline gave up on this payout, and why |

Both carry the same body, `PayoutRequested`, and the same key, the payout id.

```json
{
  "schemaVersion": 1,
  "payoutId": "9f1c4a2e-0b3d-4e6f-8a1b-2c3d4e5f6a7b",
  "amount": 125.5000,
  "currency": "BRL",
  "correlationId": "demo-trace-1",
  "requestedAt": "2026-07-27T10:15:30Z"
}
```

| Header | Topics | Value |
| --- | --- | --- |
| `X-Correlation-Id` | both | the id the request came in with |
| `traceparent` | both | the W3C trace the record belongs to |
| `X-Failure-Kind` | dead letter | `permanent` or `exhausted` |
| `X-Failure-Reason` | dead letter | the last error |
| `X-Attempts` | dead letter | how many attempts were spent |

**Every record can arrive twice.** The relay publishes before it marks, so a crash
in between repeats a record. A consumer deduplicates on the key; the worker does
it with the claim.

**The event is a hint, not a command.** The worker reads the id off it and then
claims the row. The amount it settles is the one in the table. A forged or stale
event can make the worker look, never make it pay.

## Changing the event

The API and the worker deploy separately and a topic keeps old records, so for a
while both shapes are on the wire and both are read. Three rules keep that
uneventful:

1. **Add, never remove, rename or retype.** A new field is optional for every
   reader, and a reader ignores a field it does not know.
2. **Raise `schemaVersion` when a reader has to know.** A new optional field does
   not need it. A new meaning for an old field is not allowed at any version.
3. **What cannot follow rule 1 is a new topic,** `payout.requested.v2`, written
   beside the old one until its last reader is gone.

`PayoutRequestedCompatibilityTest` holds this in place with records kept as files.
It fails when a field disappears or changes type, when an old record stops being
readable, and when an unknown field becomes an error.

A record with no `schemaVersion` is version 1. The field was added after the first
events were written, and those are still valid.

There is no schema registry. With one producer, one consumer and one repository,
those tests catch the same mistakes at build time. A second team reading the topic
is the point where a registry starts to pay for itself.

## Partitions and order

Records are keyed by payout id, so everything about one payout is in one partition
and in order. Nothing depends on order between payouts, or even within one: the
claim decides from the row, whatever order the events come in. Changing the number
of partitions therefore breaks nothing, and the count only limits how many workers
can consume at once. The compose stack creates topics with three, and a worker runs three
consumers. More workers need more partitions; past that they only help the claim scan.
