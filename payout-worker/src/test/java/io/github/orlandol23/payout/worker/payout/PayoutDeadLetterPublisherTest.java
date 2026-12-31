package io.github.orlandol23.payout.worker.payout;

import io.github.orlandol23.payout.contracts.PayoutRequested;
import io.github.orlandol23.payout.contracts.PayoutTopics;
import io.github.orlandol23.payout.outbox.OutboxRecord;
import io.github.orlandol23.payout.worker.correlation.CorrelationId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What actually goes on the dead letter topic.
 *
 * <p>The outbox is a list, because the assertions here are about the record: its
 * topic, its key, its body and its four headers. That it is committed with the
 * failure it announces is proven against PostgreSQL in {@code PayoutWorkerIT}.
 */
class PayoutDeadLetterPublisherTest {

    private static final UUID PAYOUT_ID = UUID.randomUUID();
    private static final String CORRELATION_ID = "corr-abc-123";

    private static final PayoutRequested EVENT = new PayoutRequested(
            PAYOUT_ID,
            new BigDecimal("125.5000"),
            "BRL",
            CORRELATION_ID,
            Instant.parse("2026-07-27T10:15:30Z"));

    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private final List<OutboxRecord> outbox = new ArrayList<>();
    private final PayoutDeadLetterPublisher publisher = new PayoutDeadLetterPublisher(outbox::add, jsonMapper);

    @Test
    @DisplayName("publishes the original event to payout.requested.dlt, keyed by payout id")
    void publishesTheOriginalEvent() {
        publisher.publish(EVENT, DeadLetterReason.PERMANENT, "SettlementRejectedException: account closed", 1);

        OutboxRecord record = outbox.getFirst();
        assertThat(record.topic()).isEqualTo(PayoutTopics.PAYOUT_REQUESTED_DLT);
        assertThat(record.key()).isEqualTo(PAYOUT_ID.toString());
        assertThat(jsonMapper.readValue(record.payload(), PayoutRequested.class))
                .as("the body is untouched; the diagnosis is in the headers")
                .isEqualTo(EVENT);
    }

    @Test
    @DisplayName("a permanent failure is labelled permanent, with the reason and the attempt count")
    void permanentHeaders() {
        publisher.publish(EVENT, DeadLetterReason.PERMANENT, "SettlementRejectedException: account closed", 1);

        assertThat(outbox.getFirst().headers())
                .containsEntry(PayoutDeadLetterPublisher.FAILURE_KIND_HEADER, "permanent")
                .containsEntry(PayoutDeadLetterPublisher.FAILURE_REASON_HEADER,
                        "SettlementRejectedException: account closed")
                .containsEntry(PayoutDeadLetterPublisher.ATTEMPTS_HEADER, "1")
                .containsEntry(CorrelationId.HEADER, CORRELATION_ID);
    }

    @Test
    @DisplayName("an exhausted payout is labelled exhausted, which is a different problem to diagnose")
    void exhaustedHeaders() {
        publisher.publish(EVENT, DeadLetterReason.EXHAUSTED, "SettlementUnavailableException: down", 5);

        // A rejected request needs someone to look at the request; an exhausted
        // one needs someone to look at the provider. Collapsing both into "it
        // failed" hands whoever drains this topic a pile to re-diagnose.
        assertThat(outbox.getFirst().headers())
                .containsEntry(PayoutDeadLetterPublisher.FAILURE_KIND_HEADER, "exhausted")
                .containsEntry(PayoutDeadLetterPublisher.ATTEMPTS_HEADER, "5");
    }

    @Test
    @DisplayName("a failure with no message leaves the reason header out instead of inventing one")
    void noReasonNoHeader() {
        publisher.publish(EVENT, DeadLetterReason.PERMANENT, null, 1);

        assertThat(outbox.getFirst().headers()).doesNotContainKey(PayoutDeadLetterPublisher.FAILURE_REASON_HEADER);
    }
}
