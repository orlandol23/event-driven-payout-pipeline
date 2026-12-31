package io.github.orlandol23.payout.worker.recovery;

import io.github.orlandol23.payout.contracts.PayoutRequested;
import io.github.orlandol23.payout.contracts.PayoutTopics;
import io.github.orlandol23.payout.outbox.Outbox;
import io.github.orlandol23.payout.outbox.OutboxRecord;
import io.github.orlandol23.payout.worker.correlation.CorrelationId;
import io.github.orlandol23.payout.worker.payout.DeadLetterReason;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Lists the payouts that failed and puts the ones worth retrying back in the
 * queue.
 *
 * <p>It works from the table and not from {@code payout.requested.dlt}. The topic
 * is how other systems hear about a failure; the row is the failure. Reading the
 * topic to change the row would mean trusting a copy that may be minutes old, may
 * be a duplicate, and is gone when the topic's retention runs out.
 *
 * <p><strong>The payout keeps its id, and that is the whole safety argument.</strong>
 * An exhausted payout is one whose last answer was "unavailable", and an
 * unavailable provider may still have moved the money. Replaying under the same
 * id lets the provider recognise what it already did. A fresh payout with a fresh
 * id would be a second payment.
 */
@Service
public class DeadLetterReplay {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterReplay.class);

    static final int LIST_LIMIT = 100;

    /** What became of a request to replay. */
    public enum Result {
        QUEUED,
        NOT_FOUND,
        /** Settled, still being worked on, or already put back by somebody else. */
        NOT_FAILED,
        /** The provider said no. Asking again gets the same answer. */
        NOT_RETRYABLE
    }

    private static final String LIST = """
            SELECT id, amount, currency, correlation_id, failure_kind, last_error, attempts, updated_at,
                   (SELECT count(*) FROM payout_replays r WHERE r.payout_id = payouts.id) AS replays
              FROM payouts
             WHERE status = 'FAILED'
             ORDER BY updated_at DESC
             LIMIT :limit
            """;

    private static final String LOCK = """
            SELECT status, failure_kind, amount, currency, correlation_id, attempts, last_error, created_at
              FROM payouts
             WHERE id = :id
               FOR UPDATE
            """;

    /**
     * Attempts start again from zero, because the budget was spent on an outage that
     * is presumably over, and the client's money is set aside again.
     */
    private static final String REQUEUE = """
            WITH requeued AS (
                UPDATE payouts
                   SET status          = 'PENDING',
                       attempts        = 0,
                       failure_kind    = NULL,
                       next_attempt_at = NULL,
                       updated_at      = :now
                 WHERE id = :id
                RETURNING id, amount, currency
            )
            INSERT INTO ledger_transfers (payout_id, kind, debit_account, credit_account, amount, currency, posted_at)
            SELECT id, 'replayed', 'client:funds', 'payouts:in_flight', amount, currency, :now FROM requeued
            """;

    private static final String RECORD = """
            INSERT INTO payout_replays (payout_id, requested_by, reason, previous_attempts, previous_error, created_at)
            VALUES (:id, :requestedBy, :reason, :attempts, :error, :now)
            """;

    private record Failed(String status, String kind, int attempts, String lastError, PayoutRequested event) {
    }

    private final JdbcClient jdbcClient;
    private final Outbox outbox;
    private final JsonMapper jsonMapper;
    private final Clock clock;

    public DeadLetterReplay(JdbcClient jdbcClient, Outbox outbox, JsonMapper jsonMapper, Clock clock) {
        this.jdbcClient = jdbcClient;
        this.outbox = outbox;
        this.jsonMapper = jsonMapper;
        this.clock = clock;
    }

    /** The most recent failures, newest first. */
    public List<DeadLetter> list() {
        return jdbcClient.sql(LIST)
                .param("limit", LIST_LIMIT)
                .query((rs, row) -> new DeadLetter(
                        rs.getObject("id", UUID.class),
                        rs.getBigDecimal("amount"),
                        rs.getString("currency"),
                        rs.getString("correlation_id"),
                        rs.getString("failure_kind"),
                        rs.getString("last_error"),
                        rs.getInt("attempts"),
                        rs.getInt("replays"),
                        rs.getObject("updated_at", OffsetDateTime.class).toInstant()))
                .list();
    }

    /**
     * Puts one exhausted payout back in the queue.
     *
     * <p>The row, the record of who asked and the event are one transaction. The
     * row lock makes a double click harmless: the second request waits, finds the
     * payout {@code PENDING} and is told it is no longer failed.
     */
    @Transactional
    public Result replay(UUID payoutId, String requestedBy, String reason) {
        Optional<Failed> found = lock(payoutId);
        if (found.isEmpty()) {
            return Result.NOT_FOUND;
        }
        Failed payout = found.get();
        if (!"FAILED".equals(payout.status())) {
            return Result.NOT_FAILED;
        }
        if (!DeadLetterReason.EXHAUSTED.wireValue().equals(payout.kind())) {
            return Result.NOT_RETRYABLE;
        }

        OffsetDateTime now = OffsetDateTime.ofInstant(Instant.now(clock), ZoneOffset.UTC);
        jdbcClient.sql(REQUEUE).param("id", payoutId).param("now", now).update();
        jdbcClient.sql(RECORD)
                .param("id", payoutId)
                .param("requestedBy", requestedBy)
                .param("reason", reason)
                .param("attempts", payout.attempts())
                .param("error", payout.lastError())
                .param("now", now)
                .update();
        outbox.append(new OutboxRecord(
                PayoutTopics.PAYOUT_REQUESTED,
                payoutId.toString(),
                jsonMapper.writeValueAsString(payout.event()),
                Map.of(CorrelationId.HEADER, payout.event().correlationId())));

        log.warn("Payout {} put back in the queue by {} after {} attempts: {}",
                payoutId, requestedBy, payout.attempts(), reason);
        return Result.QUEUED;
    }

    private Optional<Failed> lock(UUID payoutId) {
        return jdbcClient.sql(LOCK)
                .param("id", payoutId)
                .query((rs, row) -> new Failed(
                        rs.getString("status"),
                        rs.getString("failure_kind"),
                        rs.getInt("attempts"),
                        rs.getString("last_error"),
                        new PayoutRequested(
                                payoutId,
                                rs.getBigDecimal("amount"),
                                rs.getString("currency"),
                                rs.getString("correlation_id"),
                                rs.getObject("created_at", OffsetDateTime.class).toInstant())))
                .optional();
    }
}
