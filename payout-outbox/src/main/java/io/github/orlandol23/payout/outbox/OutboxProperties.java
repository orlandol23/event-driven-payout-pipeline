package io.github.orlandol23.payout.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/**
 * @param relayEnabled whether this process publishes. Every service that writes
 *                     to the outbox also relays by default, so either one can
 *                     drain what the other left behind
 * @param pollInterval how long the relay sleeps when nobody wakes it. A commit in
 *                     this process wakes it at once, so this bounds only what
 *                     another process left, and how often a dead broker is retried
 * @param batchSize    records published per transaction
 * @param retention    how long a published record is kept, for answering "was it
 *                     sent, and when" before it is deleted
 */
@ConfigurationProperties("payout.outbox")
public record OutboxProperties(
        @DefaultValue("true") boolean relayEnabled,
        @DefaultValue("1s") Duration pollInterval,
        @DefaultValue("100") int batchSize,
        @DefaultValue("7d") Duration retention) {
}
