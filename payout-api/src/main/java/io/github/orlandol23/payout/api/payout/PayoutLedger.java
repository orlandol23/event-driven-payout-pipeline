package io.github.orlandol23.payout.api.payout;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

/**
 * The API's one line in the ledger: the client's money is now set aside.
 *
 * <p>The worker writes the others. See {@code docs/LEDGER.md}.
 */
@Repository
public class PayoutLedger {

    private static final String ACCEPTED = """
            INSERT INTO ledger_transfers (payout_id, kind, debit_account, credit_account, amount, currency, posted_at)
            VALUES (:payoutId, 'accepted', 'client:funds', 'payouts:in_flight', :amount, :currency, :now)
            """;

    private final JdbcClient jdbcClient;

    public PayoutLedger(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    /** Only inside the transaction that creates the payout, or one could exist without the other. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void accepted(Payout payout) {
        jdbcClient.sql(ACCEPTED)
                .param("payoutId", payout.getId())
                .param("amount", payout.getAmount())
                .param("currency", payout.getCurrency())
                .param("now", OffsetDateTime.ofInstant(payout.getCreatedAt(), ZoneOffset.UTC))
                .update();
    }
}
