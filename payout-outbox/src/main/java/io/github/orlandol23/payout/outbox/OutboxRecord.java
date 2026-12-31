package io.github.orlandol23.payout.outbox;

import java.util.Map;
import java.util.Objects;

/**
 * One Kafka record, waiting in a table.
 *
 * <p>The payload is text and not an object. What was decided inside the
 * transaction is exactly what goes on the wire, even if the relay that sends it
 * is running a later version of the code.
 */
public record OutboxRecord(String topic, String key, String payload, Map<String, String> headers) {

    public OutboxRecord {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(payload, "payload");
        headers = Map.copyOf(headers);
    }
}
