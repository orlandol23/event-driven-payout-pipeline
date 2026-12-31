package io.github.orlandol23.payout.outbox;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;

/** The {@code outbox} table, written through whatever transaction is already open. */
public class JdbcOutbox implements Outbox {

    private static final String INSERT = """
            INSERT INTO outbox (topic, record_key, payload, headers, created_at)
            VALUES (:topic, :key, :payload, CAST(:headers AS jsonb), :now)
            """;

    private final JdbcClient jdbcClient;
    private final JsonMapper jsonMapper;
    private final CurrentTrace currentTrace;
    private final Clock clock;
    private final Runnable onCommit;

    /**
     * @param onCommit run after each commit that wrote a record. Wakes the relay,
     *                 so the usual delay is milliseconds and not a poll interval
     */
    public JdbcOutbox(JdbcClient jdbcClient,
                      JsonMapper jsonMapper,
                      CurrentTrace currentTrace,
                      Clock clock,
                      Runnable onCommit) {
        this.jdbcClient = jdbcClient;
        this.jsonMapper = jsonMapper;
        this.currentTrace = currentTrace;
        this.clock = clock;
        this.onCommit = onCommit;
    }

    /**
     * {@code MANDATORY}, so calling this outside a transaction fails loudly. With
     * the default propagation it would quietly open one of its own and commit the
     * record alone, which looks right in every test and loses the guarantee.
     */
    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(OutboxRecord record) {
        jdbcClient.sql(INSERT)
                .param("topic", record.topic())
                .param("key", record.key())
                .param("payload", record.payload())
                .param("headers", jsonMapper.writeValueAsString(withTrace(record.headers())))
                .param("now", OffsetDateTime.now(clock.withZone(ZoneOffset.UTC)))
                .update();

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                onCommit.run();
            }
        });
    }

    /** The relay sends from a thread that knows nothing of this request, so the trace is stored too. */
    private Map<String, String> withTrace(Map<String, String> headers) {
        String traceParent = currentTrace.traceParent();
        if (traceParent == null) {
            return headers;
        }
        Map<String, String> traced = new HashMap<>(headers);
        traced.put(CurrentTrace.TRACE_PARENT, traceParent);
        return traced;
    }
}
