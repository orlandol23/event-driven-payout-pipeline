package io.github.orlandol23.payout.api.payout.events;

import io.github.orlandol23.payout.api.correlation.CorrelationId;
import io.github.orlandol23.payout.contracts.PayoutRequested;
import io.github.orlandol23.payout.contracts.PayoutTopics;
import io.github.orlandol23.payout.outbox.OutboxRecord;
import org.junit.jupiter.api.BeforeEach;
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
 * What the API decides to say about a new payout.
 *
 * <p>The outbox is a list here, because the assertions are about the record: its
 * topic, its key, its body and its headers. That such a record is written with
 * the row and reaches a real broker is proven in {@code PayoutApiIT}, and how it
 * gets there in {@code OutboxRelayIT}.
 */
class PayoutEventPublisherTest {

    private static final PayoutRequested EVENT = new PayoutRequested(
            UUID.fromString("9f1c4a2e-0b3d-4e6f-8a1b-2c3d4e5f6a7b"),
            new BigDecimal("125.5000"),
            "BRL",
            "corr-abc-123",
            Instant.parse("2026-07-27T10:15:30Z"));

    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private final List<OutboxRecord> outbox = new ArrayList<>();

    @BeforeEach
    void publish() {
        new PayoutEventPublisher(outbox::add, jsonMapper).publish(EVENT);
    }

    @Test
    @DisplayName("the record key is the payout id, which is what pins one payout to one partition")
    void keysByPayoutId() {
        assertThat(outbox).singleElement().satisfies(record -> {
            assertThat(record.topic()).isEqualTo(PayoutTopics.PAYOUT_REQUESTED);
            assertThat(record.key()).isEqualTo(EVENT.payoutId().toString());
        });
    }

    @Test
    @DisplayName("the body deserialises back to the event, with the amount still a decimal")
    void bodySurvivesTheRoundTrip() {
        String payload = outbox.getFirst().payload();

        assertThat(jsonMapper.readValue(payload, PayoutRequested.class)).isEqualTo(EVENT);
        // Spelled out, because these are the two fields JSON quietly damages.
        assertThat(payload)
                .contains("\"amount\":125.5000")
                .contains("\"requestedAt\":\"2026-07-27T10:15:30Z\"");
    }

    @Test
    @DisplayName("the correlation id is on the record header, readable without deserialising the body")
    void correlationIdTravelsInAHeader() {
        assertThat(outbox.getFirst().headers()).containsExactlyEntriesOf(
                java.util.Map.of(CorrelationId.HEADER, "corr-abc-123"));
    }
}
