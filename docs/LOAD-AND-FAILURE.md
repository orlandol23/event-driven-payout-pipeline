# Load and failure

What the pipeline does under load, and what is left after every part of it is killed.
Back to the [README](../README.md).

```bash
./scripts/failure-test.sh
```

It starts a stack of its own, takes about six minutes and needs Docker and `jq`. CI runs
it on every pull request and puts the report on the run's summary page, so the numbers
below can be compared with today's.

## The claim

A client sends payouts and re-sends any request that gets no answer, under the same key.
Meanwhile workers, broker, API and database are killed with `SIGKILL`. Afterwards three
records have to agree, payout by payout: **what the client was told, what the table
says, and what the provider paid.** The test fails on any difference.

## The report

Commit `9699e68`, 2026-12-31, on a GitHub-hosted runner with 4 CPUs (AMD EPYC 9V45) and
15 GiB of memory. Everything ran on it: k6, the API, 3 workers, Kafka, PostgreSQL and
Grafana. [The run](https://github.com/orlandol23/event-driven-payout-pipeline/actions/runs/53001888416).

### Load

| Run | Requests a second | Accepted | API answer, ms (median / p95 / p99) | Request to confirmed, ms (median / p95 / p99) | Confirmed a second |
| --- | --- | --- | --- | --- | --- |
| Steady, 60 s | 20 | 1200 | 5 / 9 / 12 | 217 / 478 / 628 | 19.9 |
| Burst, 20 s | 150 | 3001 | 3 / 20 / 42 | 16296 / 30495 / 31934 | 56.0 |

**The provider sets the pace.** It takes 200 ms to answer, by configuration, so nine
Kafka consumers can settle 45 payouts a second and the claim scans add some more. The
steady run is mostly that 200 ms. The burst asks for three times what the workers can
settle: the API does not notice, and the payouts wait their turn in the table.

These numbers say how the design behaves. They do not say what it would do in
production: one machine ran everything, and the provider is a timer.

### Failure

| When | What | Payouts in hand |
| --- | --- | --- |
| 5 s | SIGKILL one worker, back after 3 seconds | 3 |
| 20 s | SIGKILL every worker, back after 5 seconds | 22 |
| 40 s | SIGKILL the broker, back after 10 seconds | 25 |
| 58 s | SIGTERM one worker, as a deploy does | 13 |
| 68 s | SIGKILL the API, back after 3 seconds | 12 |
| 85 s | SIGKILL PostgreSQL, back after 5 seconds | 18 |

The client re-sent 760 requests that got no good answer and gave up on none. It was too
busy re-sending to start 88 others. The last payout finished 43 seconds after the load
ended.

| In the failure run | |
| --- | --- |
| Payouts | 1912 |
| Confirmed | 1816 |
| Failed, rejected by the provider on purpose | 61 |
| Failed, out of attempts | 35 |
| Calls to the provider | 2148 |
| Payments | 1816 |
| Calls for a payout already paid, whose answer was lost on purpose | 97 |
| Calls for a payout already paid, because something was killed | 0 |

### What went wrong, in all three runs

| | |
| --- | --- |
| Accepted by the API and missing from the table | 0 |
| Created twice for one request | 0 |
| Neither confirmed nor failed | 0 |
| Confirmed and never paid | 0 |
| Paid and not confirmed | 0 |
| Paid with another amount or currency | 0 |
| Failed without exactly one dead letter | 0 |
| Dead lettered and not failed | 0 |
| Records never published | 0 |

The script has since gained two more lines, which compare the [ledger](LEDGER.md) with
both sides. They were zero in
[the run that added them](https://github.com/orlandol23/event-driven-payout-pipeline/actions/runs/53000316422).

## Reading it honestly

- **The 97 are the point.** Those payouts were sent to the provider again after it had
  paid them. With a provider that does not deduplicate on the payout id, each would
  have been a second payment. The pipeline makes the repeat safe, not impossible.
- **The kills almost never land there by themselves.** Between the provider paying and
  the row saying so there are a few milliseconds. No kill hit them in this run, and one
  did in an earlier run. That is why an amount ending in `.77` loses its answer on
  purpose, and why `CrashRecoveryIT` dies at that exact line.
- **Recovery is not instant.** Here a dead worker's payouts wait 15 seconds, the stale
  lock of this stack, and an always failing payout spends 17 on its retries. With the
  default settings the first of those is five minutes.
- **It found something.** In the first two runs the last payout finished 59 and 65
  seconds after the load, because the claim scan slept between batches with a backlog
  in front of it. It no longer waits after a full batch, and this run took 43.
- **The database is one node.** It was killed and came back with its disk. Losing the
  disk is not survived, and [is not claimed to be](FAILURES.md#what-it-does-not-survive).
