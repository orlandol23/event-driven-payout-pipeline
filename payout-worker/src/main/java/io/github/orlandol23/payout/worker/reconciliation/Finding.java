package io.github.orlandol23.payout.worker.reconciliation;

import java.util.UUID;

/**
 * One payout the two sides do not agree on.
 *
 * @param ours   what the ledger has, or null
 * @param theirs what the provider has, or null
 */
public record Finding(UUID payoutId, Kind kind, Movement ours, Movement theirs) {

    public enum Kind {
        /** The money left and the ledger does not know. A replay heals it, under the same id. */
        PAID_NOT_CONFIRMED,
        /** The ledger says paid and the provider never paid. Somebody is owed money. */
        CONFIRMED_NOT_PAID,
        /** Both have it, for different money. */
        DIFFERENT_MONEY
    }

    static Finding between(UUID payoutId, Movement ours, Movement theirs) {
        Kind kind = ours == null ? Kind.PAID_NOT_CONFIRMED
                : theirs == null ? Kind.CONFIRMED_NOT_PAID
                : Kind.DIFFERENT_MONEY;
        return new Finding(payoutId, kind, ours, theirs);
    }
}
