# Testing

Back to the [README](../README.md).

```bash
./mvnw test      # unit, web slice and embedded Kafka tests, no Docker needed
./mvnw verify    # the above, plus Testcontainers integration tests
```

143 unit, slice and embedded-Kafka tests run without Docker; 63 integration
tests need it. `mvn verify` starts real PostgreSQL 16 containers, one each for the
API, the worker and the outbox. Without Docker the integration tests are
skipped rather than failed, so `mvn test` is always runnable.

Kafka is different: every test that needs a broker runs an in-JVM KRaft one
through `spring-kafka-test`, so the listener is tested under `mvn test` on a
machine with no Docker at all. There is nothing about a broker in a container
those tests need. The database is the part that has to be the real thing.

The split is intentional. Unit tests cover the decisions a service makes,
including the ones only reachable by simulating a lost race, by making the
broker throw, or by claiming a payout whose attempt budget is already spent.
Integration tests cover the claims only real infrastructure can confirm: that
the migrations apply, that the indexes are partial, that the check constraints
reject bad rows written behind the API's back, that concurrent requests collapse
into one payout, that a record published by the API deserialises into the same
event on the consumer's side, that twelve simultaneous claims of one
payout produce exactly one winner, and that the scan skips a row another
transaction is holding rather than blocking on it.

`PayoutWorkerIT` applies the API's own migration files to its container rather
than a copy of the DDL. A claim tested against a schema nobody deploys is a
claim tested against nothing.

`CrashRecoveryIT` kills a worker at each step it takes and lets another recover, on a
clock the test moves. [What happens when it breaks](FAILURES.md) maps every failure to
the test that covers it.

The worker's Kafka tests swap PostgreSQL for a map and keep everything else:
real listener, real claim logic, real settlement, real dead letter. That proves
the pipeline without Docker and proves nothing about the SQL, which is exactly
the division of labour intended.

### Under load, with everything dying

`scripts/failure-test.sh` measures the compose stack and then kills each part of it.
It is a test: it fails when a payout is lost or paid without the pipeline knowing.
[Load and failure](LOAD-AND-FAILURE.md) explains it and holds the last report.

### CI

GitHub Actions runs `./mvnw -B verify` on every push and pull request (see
`.github/workflows/ci.yml`). The runner has Docker available, so the
Testcontainers integration tests run there rather than being skipped.

A second job builds both images, starts the whole compose stack and runs
`scripts/demo.sh` against it. The unit and integration tests replace either the
broker or the database with something in the JVM; that job is the only place the
API, a real Kafka, the worker and a real PostgreSQL meet, and it is also what
keeps the README's commands true. `scripts/recovery-drill.sh` then takes the provider
down and replays the payout that suffered for it. `scripts/check-telemetry.sh` then checks the
traces and the dashboard on the same stack; see
[Observability](OBSERVABILITY.md#checked-not-claimed).

