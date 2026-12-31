package io.github.orlandol23.payout.worker.reconciliation;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * One side's account of what was paid.
 *
 * <p>There are two: our ledger and the provider's statement. Reconciling is asking
 * both the same questions, which is why they are one interface.
 */
public interface PaymentRecord {

    /** Payments from {@code from}, included, until {@code to}, excluded. */
    List<Movement> between(Instant from, Instant to);

    /** The payment for one payout, whenever it was. */
    Optional<Movement> of(UUID payoutId);
}
