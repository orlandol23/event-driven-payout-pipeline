package io.github.orlandol23.payout.worker.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerPropertiesTest {

    @Test
    @DisplayName("a lock that a slow batch can outlive is refused at startup, naming the three values")
    void refusesALockShorterThanABatch() {
        assertThatThrownBy(() -> properties(Duration.ofMinutes(5), Duration.ofSeconds(6), 50))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll("stale-lock (PT5M)", "poll-batch-size (50)", "settlement-timeout (PT6S)");
    }

    @Test
    @DisplayName("the defaults leave room")
    void acceptsTheDefaults() {
        assertThatCode(() -> properties(Duration.ofMinutes(5), Duration.ofSeconds(5), 50)).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("an empty backoff is refused, because there would be no answer to when to retry")
    void refusesAnEmptyBackoff() {
        assertThatThrownBy(() -> new WorkerProperties(5, Duration.ofMinutes(5), Duration.ofSeconds(5), List.of(),
                Duration.ofSeconds(15), true, 50))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("backoff");
    }

    private static WorkerProperties properties(Duration staleLock, Duration settlementTimeout, int batchSize) {
        return new WorkerProperties(5, staleLock, settlementTimeout, List.of(Duration.ofMinutes(1)),
                Duration.ofSeconds(15), true, batchSize);
    }
}
