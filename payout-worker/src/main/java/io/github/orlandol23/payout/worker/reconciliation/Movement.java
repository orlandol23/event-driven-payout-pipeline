package io.github.orlandol23.payout.worker.reconciliation;

import java.math.BigDecimal;
import java.util.UUID;

/** Money that left for one payout, as one of the two sides has it. */
public record Movement(UUID payoutId, BigDecimal amount, String currency) {

    /** By value: 10.5 and 10.5000 are the same money. */
    boolean isSameMoneyAs(Movement other) {
        return amount.compareTo(other.amount) == 0 && currency.equals(other.currency);
    }
}
