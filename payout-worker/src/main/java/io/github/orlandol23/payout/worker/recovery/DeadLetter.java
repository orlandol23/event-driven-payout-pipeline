package io.github.orlandol23.payout.worker.recovery;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * A payout that failed, as an operator needs to see it.
 *
 * @param failureKind {@code exhausted} can be replayed, {@code permanent} cannot,
 *                    and null means it failed before the kind was recorded
 * @param replays     how many times somebody has already put it back
 */
public record DeadLetter(
        UUID payoutId,
        BigDecimal amount,
        String currency,
        String correlationId,
        String failureKind,
        String lastError,
        int attempts,
        int replays,
        Instant failedAt) {
}
