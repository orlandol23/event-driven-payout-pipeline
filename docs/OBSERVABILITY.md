# Observability

What the pipeline tells you while it runs, and where to look first. Back to the
[README](../README.md).

`docker compose up -d --build --wait` starts Grafana at
[localhost:3000](http://localhost:3000), already on the *Payout pipeline*
dashboard. The API and the worker push metrics and traces to it over OTLP.

## One payout, one trace

A payout crosses an HTTP request, a database row, a Kafka record and a call to a
provider. All of it is one trace, whichever way the payout travelled:

| Hop | What carries the trace |
| --- | --- |
| client to API | the W3C `traceparent` header, if the caller sends one |
| API to worker, over Kafka | a `traceparent` header, stored with the record in the outbox |
| API to worker, through the table | `payouts.trace_parent`, written with the row |

The third line is the one a tracing library does not give you. A payout whose
event is still waiting for the broker, or a retry coming due half an hour later, is found by the claim
scan, and the scan has no record to read a header from. Storing the
`traceparent` on the row lets the scan continue the original trace instead of
starting an unrelated one.

To follow a payout: find any log line about it, copy the trace id between the
second pair of brackets, and paste it into Grafana under *Explore*, *Tempo*.

```
2026-12-31T10:15:30.418Z INFO  [demo-trace-1] [0af7651916cd43dd8448eb211c80319c]
  i.g.o.p.w.p.PayoutProcessor - Settling payout 9f1c...e3 for 125.5000 BRL, attempt 1 of 5
```

## What to look at first

| Panel | Healthy | What it means when it is not |
| --- | --- | --- |
| Oldest payout still due | near zero | Nobody is doing the work: no worker, no database, or more arriving than leaving |
| Settled but not recorded | zero, always | A provider took money and the row does not say so. The payout will be sent again under the same id; a person should confirm the provider recognised it |
| Locks lost | zero | Settlement is outliving `payout.worker.stale-lock` |
| Oldest unpublished record | near zero | The broker is unreachable. Records are waiting in the outbox and nothing is lost |
| Where claims come from | mostly `event` | A switch to `scan` means Kafka is down or slow. Payouts still settle, later |

Consumer group lag is deliberately not on the dashboard. The table is the queue,
so a topic with no lag says nothing about a retry that never ran. The age of the
oldest due row says it directly.

## The meters

| Meter | Type | Tags |
| --- | --- | --- |
| `payout.outcomes` | counter | `outcome`: `confirmed`, `retry_scheduled`, `failed_permanent`, `failed_exhausted`, `lock_lost`, `settled_unrecorded` |
| `payout.claims` | counter | `source`: `event`, `scan`; `result`: `won`, `nothing_to_claim` |
| `payout.time.to.confirm` | histogram | none. From the API accepting the payout, retries included |
| `payout.settlement` | histogram | `error`: the exception the provider call ended in, or `none` |
| `payout.queue.depth` | gauge | `status`: `pending`, `processing` |
| `payout.queue.oldest.due` | gauge, seconds | none |
| `payout.outbox.records` | counter | `topic`; `result`: `published`, `failed` |
| `payout.outbox.pending` | gauge | none |
| `payout.outbox.oldest` | gauge, seconds | none |

The pipeline counters exist from startup at zero, so "never happened" and "never wired" do not
look the same. No meter carries a payout id: that would be one time series per
payout. The id is on the span and in the log instead.

## Health

`/actuator/health/readiness` checks the database and not the broker. Neither
service needs Kafka to do its job, so taking an instance out of rotation because
the broker is down would turn a slowdown into an outage.

## Logs

One readable line per event by default, with the correlation id and the trace id.
Set `PAYOUT_LOG_FORMAT=logstash` (or `ecs`, or `gelf`) for JSON, where
`correlationId`, `traceId`, `spanId` and `payoutId` are fields.

## Turning it off, or pointing it elsewhere

Export is off unless `PAYOUT_TELEMETRY_ENABLED=true`. `PAYOUT_OTLP_ENDPOINT`
takes any OTLP/HTTP collector and `PAYOUT_TRACE_SAMPLING` the share of requests
traced: 1.0 in compose, 0.1 otherwise. Nothing waits for the collector, and the
pipeline runs the same without one.

The bundled `grafana/otel-lgtm` image is published for development and demos. It
is here so that one command shows the whole picture, not as a way to run this in
production.

## Checked, not claimed

`scripts/check-telemetry.sh` runs in CI against the full stack. It sends a payout
with a known trace id and requires spans from both services in that one trace,
does it again with the broker stopped, and then runs every query on the dashboard
and requires each to return data.
