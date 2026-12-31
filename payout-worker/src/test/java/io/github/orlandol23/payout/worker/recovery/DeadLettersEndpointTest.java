package io.github.orlandol23.payout.worker.recovery;

import io.github.orlandol23.payout.worker.recovery.DeadLetterReplay.Result;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** The answers an operator gets. What a replay does is {@code PayoutWorkerIT}. */
class DeadLettersEndpointTest {

    private static final UUID PAYOUT_ID = UUID.randomUUID();

    private final DeadLetterReplay replay = mock(DeadLetterReplay.class);
    private final DeadLettersEndpoint endpoint = new DeadLettersEndpoint(replay);

    @ParameterizedTest(name = "{0} answers {1}")
    @CsvSource({"QUEUED, 200", "NOT_FOUND, 404", "NOT_FAILED, 409", "NOT_RETRYABLE, 409"})
    @DisplayName("each outcome has a status of its own")
    void mapsResultsToStatuses(Result result, int status) {
        when(replay.replay(PAYOUT_ID, "ana", "provider is back")).thenReturn(result);

        var response = endpoint.replay(PAYOUT_ID, "ana", "provider is back");

        assertThat(response.getStatus()).isEqualTo(status);
        assertThat(response.getBody()).containsEntry("result", result.name().toLowerCase(java.util.Locale.ROOT));
    }

    @Test
    @DisplayName("a replay with nobody's name on it, or no reason, is refused before it touches the payout")
    void requiresAnAccount() {
        assertThat(endpoint.replay(PAYOUT_ID, " ", "provider is back").getStatus()).isEqualTo(400);
        assertThat(endpoint.replay(PAYOUT_ID, "ana", "").getStatus()).isEqualTo(400);
        assertThat(endpoint.replay(PAYOUT_ID, "a".repeat(129), "provider is back").getStatus()).isEqualTo(400);
        verifyNoInteractions(replay);
    }
}
