package io.github.orlandol23.payout.worker.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;
import java.util.List;

/**
 * How hard the worker tries, and for how long.
 *
 * <p>A record bound at startup rather than a scatter of {@code @Value} fields:
 * every knob that governs the retry policy is in one place, typed, with its
 * default written next to it, and a typo in a property name is a startup failure
 * instead of a silent zero.
 *
 * @param maxAttempts       how many settlement attempts a payout gets before it
 *                          is failed and dead lettered. Counted at claim time, so
 *                          a worker that dies mid-settlement consumes one; that
 *                          is the conservative direction for money, because the
 *                          alternative is retrying a payment that may already
 *                          have gone through
 * @param staleLock         how long a {@code PROCESSING} row may hold its lock
 *                          before another worker may take it. This is the recovery
 *                          window for a worker that died holding a payout
 * @param settlementTimeout how long the provider gets to answer. Past it the
 *                          outcome is unknown and the attempt counts as transient
 * @param backoff           the wait after each failed attempt. The last entry
 *                          repeats for as long as the attempt budget lasts
 * @param pollInterval      delay between claim scans of the table
 * @param pollEnabled       whether the scan runs at all. Off in tests that have
 *                          no database, and a way to run a worker as a pure Kafka
 *                          consumer if one instance should own the sweeping
 * @param pollBatchSize     how many due rows one scan claims. Bounded so a backlog
 *                          is worked through in steady batches rather than in one
 *                          transaction holding thousands of locks
 */
@ConfigurationProperties("payout.worker")
public record WorkerProperties(
        @DefaultValue("5") int maxAttempts,
        @DefaultValue("5m") Duration staleLock,
        @DefaultValue("5s") Duration settlementTimeout,
        @DefaultValue({"1m", "5m", "30m"}) List<Duration> backoff,
        @DefaultValue("15s") Duration pollInterval,
        @DefaultValue("true") boolean pollEnabled,
        @DefaultValue("50") int pollBatchSize) {

    /**
     * Refuses to start with a lock that cannot outlive the work it protects.
     *
     * <p>A scan locks a whole batch at one instant and settles it one payout at a
     * time. If the batch can take longer than the lock lasts, another worker
     * starts reclaiming the tail while this one is still on its way there. No
     * payout is settled twice, because the lock is renewed before each provider
     * call and the renewal fails, but every reclaim spends an attempt, so payouts
     * run out of budget without a provider ever having been asked.
     *
     * <p>That misconfiguration works in every test and fails on the first slow
     * afternoon, so it is worth a process that will not start.
     */
    public WorkerProperties {
        backoff = List.copyOf(backoff);
        if (backoff.isEmpty()) {
            throw new IllegalArgumentException("payout.worker.backoff needs at least one delay");
        }
        Duration slowestBatch = settlementTimeout.multipliedBy(pollBatchSize);
        if (staleLock.compareTo(slowestBatch) <= 0) {
            throw new IllegalArgumentException(("payout.worker.stale-lock (%s) must be longer than poll-batch-size (%d) "
                    + "times settlement-timeout (%s), which is %s. Otherwise another worker reclaims the end of a batch "
                    + "that is still being worked through. Raise stale-lock, or lower one of the other two.")
                    .formatted(staleLock, pollBatchSize, settlementTimeout, slowestBatch));
        }
    }
}
