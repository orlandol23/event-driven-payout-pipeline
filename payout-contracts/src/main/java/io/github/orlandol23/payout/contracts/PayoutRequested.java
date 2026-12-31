package io.github.orlandol23.payout.contracts;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Published by {@code payout-api} once a payout row is durable, consumed by
 * {@code payout-worker}.
 *
 * <p>A record, so the shape is the constructor and there is no way to build a
 * half-populated event. Jackson binds records through their canonical
 * constructor, so this needs no annotations and this module needs no Jackson
 * dependency at compile scope.
 *
 * <p>The fields are the minimum a consumer needs to find and settle the payout,
 * and nothing more. In particular there is no status and no attempt count: those
 * live on the row, they change after the event is written, and copying them onto
 * the wire would put a stale value in front of a consumer that has the real one
 * a query away.
 *
 * <p>{@code payoutId} is also the partition key, so every event about one payout
 * lands on one partition. That is not what stops two workers settling the same
 * payout; the claim is.
 *
 * <p>The two services deploy separately, so an old consumer will meet a new event
 * and the other way round. {@code docs/EVENTS.md} has the rule that keeps that
 * safe, and {@code PayoutRequestedCompatibilityTest} fails when it is broken.
 *
 * @param schemaVersion which version of this shape the producer wrote. Events
 *                      published before the field existed have none and are read
 *                      as version 1, which is the shape they had
 * @param payoutId      primary key of the {@code payouts} row this event is about
 * @param amount        the payout amount, at the scale the row stores it
 * @param currency      ISO 4217 alphabetic code, upper case
 * @param correlationId ties the event to the HTTP request that caused it; also
 *                      travels in the {@code X-Correlation-Id} record header so a
 *                      consumer can read it without deserialising the body
 * @param requestedAt   when the API accepted the request, not when it published
 */
public record PayoutRequested(
        Integer schemaVersion,
        UUID payoutId,
        BigDecimal amount,
        String currency,
        String correlationId,
        Instant requestedAt) {

    /** The version this build writes. Raised when a field is added. */
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public PayoutRequested {
        if (schemaVersion == null) {
            schemaVersion = 1;
        }
    }

    /** What a producer calls: an event in the current version. */
    public PayoutRequested(UUID payoutId,
                           BigDecimal amount,
                           String currency,
                           String correlationId,
                           Instant requestedAt) {
        this(CURRENT_SCHEMA_VERSION, payoutId, amount, currency, correlationId, requestedAt);
    }
}
