package io.github.orlandol23.payout.worker.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;

/**
 * What the worker counts, in the vocabulary of the pipeline.
 *
 * <p>One class owns every meter name and tag, because a dashboard and an alert
 * are consumers of those names exactly as a service is a consumer of a topic
 * name. Scattered string literals would let a rename break a graph silently.
 *
 * <p>Every counter is registered up front rather than on first use. A lost lock
 * is supposed to be zero, and a series that does not exist until the first
 * incident cannot be told apart from a metric that was never wired.
 */
@Component
public class PayoutMetrics {

    /** How a claimed payout left this worker's hands. */
    public enum Outcome {
        /** Settled and recorded. */
        CONFIRMED,
        /** Failed transiently, due again later. */
        RETRY_SCHEDULED,
        /** Rejected by the provider. Terminal. */
        FAILED_PERMANENT,
        /** Ran out of attempts. Terminal. */
        FAILED_EXHAUSTED,
        /** Another worker owned the row by the time this one tried to write. It changed nothing. */
        LOCK_LOST,
        /**
         * The provider settled it and the row could not be updated, because the
         * lock had been reclaimed. The provider is about to be called a second
         * time, so this is the one that should page somebody.
         */
        SETTLED_UNRECORDED
    }

    /** Which of the two paths brought the payout here. */
    public enum Source { EVENT, SCAN }

    private final Map<Outcome, Counter> outcomes = new EnumMap<>(Outcome.class);
    private final Map<Source, Counter> claimsWon = new EnumMap<>(Source.class);
    private final Counter eventsWithNothingToClaim;
    private final Counter deadLettersPublished;
    private final Counter deadLettersLost;
    private final Timer timeToConfirm;

    public PayoutMetrics(MeterRegistry registry) {
        for (Outcome outcome : Outcome.values()) {
            outcomes.put(outcome, Counter.builder("payout.outcomes")
                    .description("Claimed payouts by how they left the worker")
                    .tag("outcome", tag(outcome))
                    .register(registry));
        }
        for (Source source : Source.values()) {
            claimsWon.put(source, claims(registry, tag(source), "won"));
        }
        eventsWithNothingToClaim = claims(registry, tag(Source.EVENT), "nothing_to_claim");
        deadLettersPublished = deadLetters(registry, "published");
        deadLettersLost = deadLetters(registry, "failed");
        timeToConfirm = Timer.builder("payout.time.to.confirm")
                .description("From the API accepting a payout to the worker confirming it, retries included")
                .publishPercentileHistogram()
                .register(registry);
    }

    public void finished(Outcome outcome) {
        outcomes.get(outcome).increment();
    }

    public void confirmedAfter(Duration sinceRequested) {
        finished(Outcome.CONFIRMED);
        timeToConfirm.record(sinceRequested);
    }

    public void claimed(Source source, int payouts) {
        claimsWon.get(source).increment(payouts);
    }

    /** A redelivery, a duplicate, or a row the scan got to first. Normal, and worth seeing. */
    public void nothingToClaim() {
        eventsWithNothingToClaim.increment();
    }

    public void deadLetterPublished() {
        deadLettersPublished.increment();
    }

    public void deadLetterLost() {
        deadLettersLost.increment();
    }

    private static Counter claims(MeterRegistry registry, String source, String result) {
        return Counter.builder("payout.claims")
                .description("Claims by the path that led to them and whether there was a row to take")
                .tag("source", source)
                .tag("result", result)
                .register(registry);
    }

    private static Counter deadLetters(MeterRegistry registry, String result) {
        return Counter.builder("payout.dead.letters")
                .description("Dead letters by whether the broker accepted them")
                .tag("result", result)
                .register(registry);
    }

    private static String tag(Enum<?> value) {
        return value.name().toLowerCase(java.util.Locale.ROOT);
    }
}
