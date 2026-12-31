package io.github.orlandol23.payout.worker.settlement;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** The provider's books for tests with no database. */
public class InMemoryProviderBooks implements ProviderBooks {

    private final Set<UUID> paid = ConcurrentHashMap.newKeySet();

    @Override
    public boolean pay(SettlementInstruction instruction) {
        return paid.add(instruction.payoutId());
    }

    @Override
    public boolean hasPaid(SettlementInstruction instruction) {
        return paid.contains(instruction.payoutId());
    }

    @Override
    public void refuse(SettlementInstruction instruction, Refusal refusal) {
        // Nothing to remember: a refusal does not change what the next call gets.
    }
}
