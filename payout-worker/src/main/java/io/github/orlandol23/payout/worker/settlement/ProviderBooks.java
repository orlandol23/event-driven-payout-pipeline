package io.github.orlandol23.payout.worker.settlement;

/**
 * What the simulated provider writes down about the calls it gets.
 *
 * <p>The provider's side of the wall. The pipeline never reads this: it only knows
 * what {@link SettlementGateway} told it, as with a real provider.
 */
interface ProviderBooks {

    /** Why a call moved no money. */
    enum Refusal { UNAVAILABLE, REJECTED }

    /**
     * Pays, unless this payout id was already paid.
     *
     * <p>Decided and recorded in one step, so two simultaneous calls for one payout
     * are one payment and one repetition.
     *
     * @return whether this call is the one that moved the money
     */
    boolean pay(SettlementInstruction instruction);

    /** Whether this payout id was already paid. Only a shortcut; {@link #pay} decides. */
    boolean hasPaid(SettlementInstruction instruction);

    void refuse(SettlementInstruction instruction, Refusal refusal);
}
