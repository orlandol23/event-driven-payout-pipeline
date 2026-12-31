package io.github.orlandol23.payout.worker.payout;

import io.github.orlandol23.payout.worker.config.WorkerProperties;
import io.github.orlandol23.payout.worker.observability.PayoutMetrics;
import io.github.orlandol23.payout.worker.observability.PayoutMetrics.Outcome;
import io.github.orlandol23.payout.worker.settlement.ErrorClassifier;
import io.github.orlandol23.payout.worker.settlement.FailureKind;
import io.github.orlandol23.payout.worker.settlement.SettlementGateway;
import io.github.orlandol23.payout.worker.settlement.SettlementInstruction;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Claim, settle, and decide what a failure means.
 *
 * <p>All the pipeline's judgement lives here, and nothing else does. The
 * listener knows about Kafka and not about retries; the poller knows about the
 * schedule and not about settlement; the repository knows about SQL. This class
 * is where a payout's outcome is chosen, which is why it is the one the unit
 * tests spend their time on.
 *
 * <p>The four outcomes:
 *
 * <ul>
 *   <li><strong>Nothing to claim.</strong> Another worker has it, it is already
 *       terminal, or a retry is not due. Debug and return: a redelivered event
 *       is supposed to be a no-op.</li>
 *   <li><strong>Settled.</strong> {@code CONFIRMED}, lock released.</li>
 *   <li><strong>Transient failure with attempts left.</strong> Back to
 *       {@code PENDING} with {@code next_attempt_at} set by the backoff.</li>
 *   <li><strong>Permanent failure, or the last attempt.</strong> {@code FAILED}
 *       and dead lettered, with the two cases distinguished on the record.</li>
 * </ul>
 */
@Component
public class PayoutProcessor {

    private static final Logger log = LoggerFactory.getLogger(PayoutProcessor.class);

    /** MDC key, so structured logs can be searched by payout without parsing the message. */
    static final String PAYOUT_ID_MDC_KEY = "payoutId";

    private final PayoutClaimRepository repository;
    private final SettlementGateway settlementGateway;
    private final ErrorClassifier errorClassifier;
    private final BackoffSchedule backoffSchedule;
    private final PayoutDeadLetterPublisher deadLetterPublisher;
    private final WorkerProperties properties;
    private final PayoutMetrics metrics;
    private final ObservationRegistry observations;
    private final TransactionOperations transactions;
    private final Clock clock;

    public PayoutProcessor(PayoutClaimRepository repository,
                           SettlementGateway settlementGateway,
                           ErrorClassifier errorClassifier,
                           BackoffSchedule backoffSchedule,
                           PayoutDeadLetterPublisher deadLetterPublisher,
                           WorkerProperties properties,
                           PayoutMetrics metrics,
                           ObservationRegistry observations,
                           TransactionOperations transactions,
                           Clock clock) {
        this.repository = repository;
        this.settlementGateway = settlementGateway;
        this.errorClassifier = errorClassifier;
        this.backoffSchedule = backoffSchedule;
        this.deadLetterPublisher = deadLetterPublisher;
        this.properties = properties;
        this.metrics = metrics;
        this.observations = observations;
        this.transactions = transactions;
        this.clock = clock;
    }

    /**
     * Tries to take a payout and, if it gets it, sees it through.
     *
     * <p>The entry point for an event off {@code payout.requested}. Losing the
     * claim is the expected case, not an error: it is what a redelivery, a
     * duplicate, or a row the claim scan already picked up looks like from here.
     *
     * @return whether this call actually did any work
     */
    public boolean claimAndProcess(UUID payoutId) {
        Optional<ClaimedPayout> claimed = repository.claim(payoutId, Instant.now(clock));
        if (claimed.isEmpty()) {
            // DEBUG, not WARN. On a healthy pipeline this fires for every
            // redelivery and every row the poller got to first, and a log line
            // that cries wolf on the normal case is a log line people filter out
            // before it ever says something true.
            log.debug("Payout {} was not claimable: already settled, held by another worker, or not due yet",
                    payoutId);
            metrics.nothingToClaim();
            return false;
        }
        metrics.claimed(PayoutMetrics.Source.EVENT, 1);
        process(claimed.get());
        return true;
    }

    /**
     * Settles a payout this worker already holds.
     *
     * <p>Public because the claim scan claims in batches and then hands each row
     * here, rather than claiming twice.
     */
    public void process(ClaimedPayout claimed) {
        try (var ignored = MDC.putCloseable(PAYOUT_ID_MDC_KEY, claimed.id().toString())) {
            settleAndRecord(claimed);
        }
    }

    private void settleAndRecord(ClaimedPayout claimed) {
        if (claimed.attempts() > properties.maxAttempts()) {
            // Only reachable by reclaiming a stale lock on a payout that had
            // already spent its budget: the worker holding it died after the
            // final attempt was counted and before it could record the outcome.
            // Settling again would be an attempt past the limit, which for money
            // is the one thing the limit exists to prevent.
            log.warn("Payout {} was reclaimed with {} attempts against a budget of {}; failing without settling",
                    claimed.id(), claimed.attempts(), properties.maxAttempts());
            giveUp(claimed, DeadLetterReason.EXHAUSTED,
                    "Attempt budget of %d was already spent when the stale lock was reclaimed"
                            .formatted(properties.maxAttempts()));
            return;
        }

        // Prove the lock is still ours immediately before spending money, not
        // only when the batch was claimed. A claim scan stamps every row in a
        // batch at the same instant and then settles them one at a time, so the
        // tail of a large batch can go stale while this worker is still holding
        // it. Renewing here measures the lock from the work rather than from the
        // scan, and a renewal that updates nothing is this worker being told the
        // row is no longer its own while that still costs nothing.
        if (!repository.renewLock(claimed.id(), claimed.lockToken(), Instant.now(clock))) {
            log.warn("Payout {} was reclaimed by another worker before this one could settle it; "
                            + "abandoning it without calling the provider",
                    claimed.id());
            metrics.finished(Outcome.LOCK_LOST);
            return;
        }

        log.info("Settling payout {} for {} {}, attempt {} of {}",
                claimed.id(), claimed.amount(), claimed.currency(),
                claimed.attempts(), properties.maxAttempts());

        try {
            callProvider(claimed);
        } catch (RuntimeException failure) {
            handleFailure(claimed, failure);
            return;
        }

        // A rejected confirm means the settlement above happened and the table
        // has no record of it. There is nothing this worker can do about that on
        // its own, so the one thing it must not do is stay quiet: the payout is
        // claimable again and the next holder will call the provider a second
        // time, which only the provider's own idempotency then stops.
        if (!repository.confirm(claimed.id(), claimed.lockToken(), Instant.now(clock))) {
            log.error("Payout {} settled but could not be confirmed: this worker's lock was reclaimed "
                            + "while the provider was being called. The payout is claimable again and "
                            + "will be re-sent under the same payout id, so it is the provider's "
                            + "idempotency that decides whether money moves twice. Needs a human.",
                    claimed.id());
            metrics.finished(Outcome.SETTLED_UNRECORDED);
            return;
        }
        metrics.confirmedAfter(Duration.between(claimed.requestedAt(), Instant.now(clock)));
        log.info("Confirmed payout {} on attempt {}", claimed.id(), claimed.attempts());
    }

    /**
     * The provider call, timed and traced as one observation.
     *
     * <p>Around the call and nothing else, so its latency and its {@code error}
     * tag describe the provider and not the database writes either side of it.
     * The payout id goes on the span only: as a metric tag it would create one
     * time series per payout.
     */
    private void callProvider(ClaimedPayout claimed) {
        Observation.createNotStarted("payout.settlement", observations)
                .contextualName("settle payout")
                .highCardinalityKeyValue("payout.id", claimed.id().toString())
                .highCardinalityKeyValue("payout.attempt", String.valueOf(claimed.attempts()))
                .observe(() -> settlementGateway.settle(new SettlementInstruction(
                        claimed.id(), claimed.amount(), claimed.currency(), claimed.correlationId())));
    }

    /**
     * Turns a settlement failure into the next state of the row.
     *
     * <p>{@link RuntimeException} rather than the settlement types, on purpose.
     * A gateway that throws something unforeseen, a driver, a serialisation
     * error, is exactly the case {@link ErrorClassifier} exists for, and letting
     * it escape here would leave the payout {@code PROCESSING} under a lock that
     * nothing releases until the stale-lock timeout.
     */
    private void handleFailure(ClaimedPayout claimed, RuntimeException failure) {
        FailureKind kind = errorClassifier.classify(failure);
        String reason = describe(failure);

        if (kind == FailureKind.PERMANENT) {
            log.warn("Payout {} failed permanently on attempt {}: {}",
                    claimed.id(), claimed.attempts(), reason, failure);
            giveUp(claimed, DeadLetterReason.PERMANENT, reason);
            return;
        }

        if (claimed.attempts() >= properties.maxAttempts()) {
            log.warn("Payout {} exhausted its {} attempts, last failure: {}",
                    claimed.id(), properties.maxAttempts(), reason, failure);
            giveUp(claimed, DeadLetterReason.EXHAUSTED, reason);
            return;
        }

        Instant now = Instant.now(clock);
        Instant nextAttemptAt = backoffSchedule.nextAttemptAt(claimed.attempts(), now);
        if (!repository.scheduleRetry(claimed.id(), claimed.lockToken(), nextAttemptAt, reason, now)) {
            logLostLock(claimed, "schedule a retry");
            return;
        }
        metrics.finished(Outcome.RETRY_SCHEDULED);
        log.warn("Payout {} failed transiently on attempt {} of {}, next attempt at {}: {}",
                claimed.id(), claimed.attempts(), properties.maxAttempts(), nextAttemptAt, reason, failure);
    }

    /**
     * A transition this worker no longer had the right to make.
     *
     * <p>Always logged, never swallowed. Before the lock token existed these
     * updates were fired and their row count discarded, so a worker overwriting
     * a payout it had lost, or failing to record one it had settled, left no
     * trace at all. The token turns both into a rejected update, and this is
     * what makes the rejection visible instead of merely harmless.
     */
    private void logLostLock(ClaimedPayout claimed, String attemptedTransition) {
        metrics.finished(Outcome.LOCK_LOST);
        log.warn("Payout {} could not {}: this worker's lock was reclaimed while it was settling. "
                        + "Another worker owns the payout now and its outcome is the one that counts.",
                claimed.id(), attemptedTransition);
    }

    /**
     * Terminal failure: the row and its dead letter, in one transaction.
     *
     * <p>Nothing ever looks at a {@code FAILED} row again, so a dead letter that
     * could be lost separately would be lost for good. Committed together, a
     * crash at any point leaves either both or neither, and with neither the row
     * is still {@code PROCESSING} under a lock that goes stale and is reclaimed.
     */
    private void giveUp(ClaimedPayout claimed, DeadLetterReason reason, String lastError) {
        boolean failed = transactions.execute(status -> {
            if (!repository.fail(claimed.id(), claimed.lockToken(), reason, lastError, Instant.now(clock))) {
                // No dead letter either. The row is not FAILED, so it is not
                // finished, and announcing a terminal failure for a payout another
                // worker is still settling would put a lie on the dead letter topic.
                return false;
            }
            deadLetterPublisher.publish(claimed.toEvent(), reason, lastError, claimed.attempts());
            return true;
        });
        if (!failed) {
            logLostLock(claimed, "be failed");
            return;
        }
        metrics.finished(reason == DeadLetterReason.PERMANENT
                ? Outcome.FAILED_PERMANENT
                : Outcome.FAILED_EXHAUSTED);
    }

    /**
     * What goes in {@code last_error}: the exception type and its message,
     * truncated to the column.
     *
     * <p>The type is included because the message alone is often a bare
     * "Connection reset" that says nothing about which layer produced it. The
     * stack trace is not, because it belongs in the log, under the correlation
     * id, where it can be read in full and expires on the log's retention.
     */
    private static String describe(Throwable failure) {
        String message = failure.getMessage();
        String described = message == null
                ? failure.getClass().getSimpleName()
                : failure.getClass().getSimpleName() + ": " + message;
        return PayoutClaimRepository.truncateLastError(described);
    }
}
