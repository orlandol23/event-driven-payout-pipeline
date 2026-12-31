package io.github.orlandol23.payout.api.payout.events;

import io.github.orlandol23.payout.api.correlation.CorrelationId;
import io.github.orlandol23.payout.contracts.PayoutRequested;
import io.github.orlandol23.payout.contracts.PayoutTopics;
import io.github.orlandol23.payout.outbox.Outbox;
import io.github.orlandol23.payout.outbox.OutboxRecord;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;

/**
 * Turns a payout event into the record that will carry it.
 *
 * <p>One class, one topic, no branching, and no broker: the record is written to
 * the {@link Outbox} in the transaction that creates the payout, and the relay
 * puts it on the wire. A request is therefore never slower, and never different,
 * because Kafka is down.
 */
@Component
public class PayoutEventPublisher {

    private final Outbox outbox;
    private final JsonMapper jsonMapper;

    public PayoutEventPublisher(Outbox outbox, JsonMapper jsonMapper) {
        this.outbox = outbox;
        this.jsonMapper = jsonMapper;
    }

    /**
     * Queues a {@code payout.requested} event, keyed by payout id, in the current
     * transaction.
     *
     * <p>The key puts every event about one payout on one partition. It is not
     * what stops two workers settling the same payout; the claim is.
     *
     * <p>The correlation id travels twice: in the body, because a consumer that
     * deserialises the event should not have to look elsewhere for it, and in an
     * {@code X-Correlation-Id} record header, because a consumer that cannot
     * deserialise the event still has to be able to say which request produced
     * the poison message.
     */
    public void publish(PayoutRequested event) {
        outbox.append(new OutboxRecord(
                PayoutTopics.PAYOUT_REQUESTED,
                event.payoutId().toString(),
                jsonMapper.writeValueAsString(event),
                Map.of(CorrelationId.HEADER, event.correlationId())));
    }
}
