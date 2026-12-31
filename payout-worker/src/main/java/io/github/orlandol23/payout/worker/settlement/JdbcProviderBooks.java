package io.github.orlandol23.payout.worker.settlement;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Locale;

/**
 * The provider's books, in a schema the rest of the pipeline does not touch.
 *
 * <p>In the pipeline's own database, which no real provider would be. It keeps the
 * demo to one command, and what matters is still true of it: the payment commits
 * on its own, before the worker records anything, so a worker that dies in between
 * leaves exactly the disagreement a real provider would.
 */
@Repository
class JdbcProviderBooks implements ProviderBooks {

    private static final String PAY = """
            INSERT INTO simulated_provider.calls (payout_id, amount, currency, outcome, called_at)
            VALUES (:payoutId, :amount, :currency, 'paid', :now)
            ON CONFLICT (payout_id) WHERE outcome = 'paid' DO NOTHING
            """;

    private static final String RECORD = """
            INSERT INTO simulated_provider.calls (payout_id, amount, currency, outcome, called_at)
            VALUES (:payoutId, :amount, :currency, :outcome, :now)
            """;

    private static final String HAS_PAID = """
            SELECT EXISTS (SELECT 1 FROM simulated_provider.calls WHERE payout_id = :payoutId AND outcome = 'paid')
            """;

    private final JdbcClient jdbcClient;
    private final Clock clock;

    JdbcProviderBooks(JdbcClient jdbcClient, Clock clock) {
        this.jdbcClient = jdbcClient;
        this.clock = clock;
    }

    @Override
    public boolean pay(SettlementInstruction instruction) {
        boolean paid = write(PAY, instruction).update() == 1;
        if (!paid) {
            record(instruction, "repeated");
        }
        return paid;
    }

    @Override
    public boolean hasPaid(SettlementInstruction instruction) {
        return jdbcClient.sql(HAS_PAID)
                .param("payoutId", instruction.payoutId())
                .query(Boolean.class)
                .single();
    }

    @Override
    public void refuse(SettlementInstruction instruction, Refusal refusal) {
        record(instruction, refusal.name().toLowerCase(Locale.ROOT));
    }

    private void record(SettlementInstruction instruction, String outcome) {
        write(RECORD, instruction).param("outcome", outcome).update();
    }

    private JdbcClient.StatementSpec write(String sql, SettlementInstruction instruction) {
        return jdbcClient.sql(sql)
                .param("payoutId", instruction.payoutId())
                .param("amount", instruction.amount())
                .param("currency", instruction.currency())
                .param("now", OffsetDateTime.ofInstant(Instant.now(clock), ZoneOffset.UTC));
    }
}
