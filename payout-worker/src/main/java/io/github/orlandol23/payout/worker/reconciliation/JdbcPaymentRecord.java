package io.github.orlandol23.payout.worker.reconciliation;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** A side that is a table: which one, and which of its rows are payments, is the difference. */
final class JdbcPaymentRecord implements PaymentRecord {

    private static final RowMapper<Movement> MOVEMENT = (rs, row) -> new Movement(
            rs.getObject("payout_id", UUID.class), rs.getBigDecimal("amount"), rs.getString("currency"));

    private final JdbcClient jdbcClient;
    private final String between;
    private final String of;

    private JdbcPaymentRecord(JdbcClient jdbcClient, String payments, String time) {
        this.jdbcClient = jdbcClient;
        this.between = "SELECT payout_id, amount, currency FROM %s AND %s >= :from AND %s < :to"
                .formatted(payments, time, time);
        this.of = "SELECT payout_id, amount, currency FROM %s AND payout_id = :payoutId".formatted(payments);
    }

    static PaymentRecord ledger(JdbcClient jdbcClient) {
        return new JdbcPaymentRecord(jdbcClient, "ledger_transfers WHERE kind = 'confirmed'", "posted_at");
    }

    /** Stands in for the statement a real provider would send, and is read the same way: after the fact. */
    static PaymentRecord simulatedProvider(JdbcClient jdbcClient) {
        return new JdbcPaymentRecord(jdbcClient, "simulated_provider.calls WHERE outcome = 'paid'", "called_at");
    }

    @Override
    public List<Movement> between(Instant from, Instant to) {
        return jdbcClient.sql(between).param("from", at(from)).param("to", at(to)).query(MOVEMENT).list();
    }

    @Override
    public Optional<Movement> of(UUID payoutId) {
        return jdbcClient.sql(of).param("payoutId", payoutId).query(MOVEMENT).optional();
    }

    private static OffsetDateTime at(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
}
