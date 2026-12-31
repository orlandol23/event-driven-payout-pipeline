# Design decisions

Back to the [README](../README.md).

The reasoning behind each choice is written in the code, next to the code it
explains. The eight that matter most:

1. **Idempotency is a database constraint, not an `if` statement.** The service
   does look the key up first, but only as a fast path. Correctness comes from
   `ux_payouts_idempotency_key`: concurrent requests race into the index, one
   insert wins, and the loser catches the violation and is handed the winner's
   row. A check-then-insert has a window between the two; an index does not.
   `PayoutApiIT` fires twelve simultaneous identical requests and asserts that
   exactly one row exists.

2. **`PayoutService.create` is deliberately not `@Transactional`.** The
   transaction covers exactly two inserts, the payout and its event. The recovery
   path reads the database after catching a constraint violation, and inside the
   violated transaction that read fails, because it is already marked rollback
   only. Ending the transaction first is what makes the recovery possible.

3. **`ddl-auto: validate`, with Flyway owning the schema.** `update` lets a
   mapping change rewrite production DDL in an order nobody reviewed. `validate`
   inverts it: the migration is the truth, and the application refuses to start
   if the entities have drifted from it.

4. **Testcontainers, not H2.** The design depends on partial unique indexes and
   on how PostgreSQL behaves when two transactions collide on one. H2 reproduces
   neither. A test that passes on a database you do not deploy is a test that
   lies.

5. **`Clock` is injected.** `Instant.now()` inside a service can only ever be
   asserted as "roughly now", which is how tests get flaky. It is also what makes
   the backoff assertable: the claim statements take the instant as a parameter
   rather than calling SQL's `now()`, so a fixed clock puts an exact
   `next_attempt_at` in the row and the test asserts that instant, not a window
   around it, and nothing has to sleep.

6. **The Kafka key is the payout id, and the acknowledgement is manual.** The
   key is what puts every event about one payout on one partition, in order, in
   front of one consumer. It is not what stops two workers settling the same
   payout, and it is worth being exact about that: the claim scan reaches rows
   without going through Kafka at all, and the stale-lock arm of the claim
   exists precisely to let a second worker take a row the first one is holding.
   What keeps two workers off one payout is the conditional `UPDATE` and the
   lock token it mints, not the partition.
   The manual acknowledgement is what makes the committed offset mean "the
   listener finished" rather than "a timer fired": with auto-commit, a worker
   that dies mid-settlement comes back to a payout Kafka believes was handled.
   The listener acknowledges on every path, failures included: an unacknowledged
   record comes straight back, fails the same way and stops the consumer making
   progress on everything else, while the row it failed on is still in the table
   for the scan to find.

7. **The attempt is counted at claim time, not when a result comes back.** So a
   worker that dies mid-settlement has already spent an attempt, and a payout
   that crashes five workers is dead lettered rather than retried forever. The
   alternative counts only completed attempts, which sounds fairer and means a
   settlement that may already have reached a provider is retried for free. For
   money the conservative direction is the one that risks a payout arriving late
   over one arriving twice. The stale-lock recovery carries the same rule: a row
   reclaimed with its budget already spent is failed *without* being settled
   again.

8. **The worker never touches the API's JPA entity.** It reaches `payouts`
   through one repository of hand written statements, and there is no
   `spring-boot-starter-data-jpa` on its classpath at all, so the boundary is a
   fact of the build rather than a rule someone has to remember. It is also the
   right tool: what makes the claim correct is the exact `WHERE` clause, and an
   ORM's optimistic locking would throw where this needs a silent zero-row
   update. Flyway is absent from that classpath for the same reason, at runtime:
   the API owns the schema and migrates it on start.

