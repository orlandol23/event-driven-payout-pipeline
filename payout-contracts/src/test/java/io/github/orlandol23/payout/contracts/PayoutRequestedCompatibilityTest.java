package io.github.orlandol23.payout.contracts;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Old events, read by this build, and this build's events, read by an old one.
 *
 * <p>The API and the worker deploy separately and a topic keeps records for days,
 * so both happen on every release. The files under {@code events/} are records as
 * they were really written. They are never edited: a change that needs one edited
 * is a change that breaks a consumer, and belongs on a new topic. See
 * {@code docs/EVENTS.md}.
 */
class PayoutRequestedCompatibilityTest {

    private static final PayoutRequested EXPECTED = new PayoutRequested(
            1,
            UUID.fromString("9f1c4a2e-0b3d-4e6f-8a1b-2c3d4e5f6a7b"),
            new BigDecimal("125.5000"),
            "BRL",
            "demo-trace-1",
            Instant.parse("2026-07-27T10:15:30Z"));

    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    @DisplayName("an event written before the version field existed is read as version 1")
    void readsUnversionedEvents() throws IOException {
        assertThat(mapper.readValue(file("payout-requested-unversioned.json"), PayoutRequested.class))
                .isEqualTo(EXPECTED);
    }

    @Test
    @DisplayName("a version 1 event is still read, field for field")
    void readsVersionOne() throws IOException {
        assertThat(mapper.readValue(file("payout-requested-v1.json"), PayoutRequested.class)).isEqualTo(EXPECTED);
    }

    @Test
    @DisplayName("a field added by a newer producer is ignored, not an error")
    void ignoresFieldsFromTheFuture() throws IOException {
        ObjectNode fromTheFuture = (ObjectNode) mapper.readTree(file("payout-requested-v1.json"));
        fromTheFuture.put("schemaVersion", 2);
        fromTheFuture.put("beneficiaryReference", "added in version 2");

        PayoutRequested event = mapper.treeToValue(fromTheFuture, PayoutRequested.class);

        assertThat(event.schemaVersion()).isEqualTo(2);
        assertThat(event.payoutId()).isEqualTo(EXPECTED.payoutId());
    }

    @Test
    @DisplayName("every field a version 1 consumer reads is still written, with the same JSON type")
    void neverRemovesOrRetypesAField() throws IOException {
        JsonNode versionOne = mapper.readTree(file("payout-requested-v1.json"));
        JsonNode today = mapper.valueToTree(EXPECTED);

        versionOne.propertyNames().forEach(name -> {
            assertThat(today.has(name)).as("field '%s' is still on the wire", name).isTrue();
            assertThat(today.get(name).getNodeType())
                    .as("field '%s' keeps its type", name)
                    .isEqualTo(versionOne.get(name).getNodeType());
        });
    }

    private static String file(String name) throws IOException {
        try (InputStream in = PayoutRequestedCompatibilityTest.class.getResourceAsStream("/events/" + name)) {
            assertThat(in).as(name).isNotNull();
            return new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }
    }
}
