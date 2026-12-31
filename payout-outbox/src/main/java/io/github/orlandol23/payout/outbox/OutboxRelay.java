package io.github.orlandol23.payout.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionOperations;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Publishes what the outbox holds, and marks it only once the broker has it.
 *
 * <p><strong>At least once, never at most once.</strong> A crash between the
 * broker's acknowledgement and the commit that marks the record publishes it
 * again. The opposite order would lose it, and a duplicate is harmless here: the
 * worker's claim turns a second {@code payout.requested} into a no-op.
 *
 * <p>Records are marked, not tracked with a cursor. Ids are handed out before
 * transactions commit, so record 7 can become visible after record 8 has been
 * published; a relay that remembered "everything up to 8" would never look back.
 *
 * <p>Any number of relays can run. {@code FOR UPDATE SKIP LOCKED} gives each its
 * own batch, at the price of ordering between batches, which nothing here relies
 * on: no two records in this pipeline need to arrive in a particular order.
 */
public class OutboxRelay implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    /**
     * Below the web server and the Kafka listeners, so on shutdown this stops
     * after them and still publishes what their last units of work wrote.
     */
    static final int PHASE = 0;

    private static final Duration STOP_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration PURGE_INTERVAL = Duration.ofHours(1);
    private static final int PURGE_BATCH = 1000;

    private static final String TAKE_BATCH = """
            SELECT id, topic, record_key, payload, headers
              FROM outbox
             WHERE published_at IS NULL
             ORDER BY id
             LIMIT :limit
               FOR UPDATE SKIP LOCKED
            """;

    private static final String MARK_PUBLISHED = """
            UPDATE outbox SET published_at = :now WHERE id IN (:ids)
            """;

    private static final String BACKLOG = """
            SELECT count(*) AS pending,
                   COALESCE(EXTRACT(EPOCH FROM CAST(:now AS timestamptz) - min(created_at)), 0) AS oldest_seconds
              FROM outbox
             WHERE published_at IS NULL
            """;

    private static final String PURGE = """
            DELETE FROM outbox
             WHERE id IN (SELECT id FROM outbox WHERE published_at < :before LIMIT :limit)
            """;

    private static final TypeReference<Map<String, String>> HEADERS = new TypeReference<>() {
    };

    private record Pending(long id, ProducerRecord<String, String> record) {
    }

    private record Backlog(long pending, double oldestSeconds) {
    }

    private final JdbcClient jdbcClient;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionOperations transactions;
    private final JsonMapper jsonMapper;
    private final OutboxProperties properties;
    private final MeterRegistry meters;
    private final Clock clock;

    private final Semaphore wakeUp = new Semaphore(0);
    private volatile boolean running;
    private volatile Backlog backlog;
    private Thread thread;
    private Instant nextPurge = Instant.EPOCH;

    public OutboxRelay(JdbcClient jdbcClient,
                       KafkaTemplate<String, String> kafkaTemplate,
                       TransactionOperations transactions,
                       JsonMapper jsonMapper,
                       OutboxProperties properties,
                       MeterRegistry meters,
                       Clock clock) {
        this.jdbcClient = jdbcClient;
        this.kafkaTemplate = kafkaTemplate;
        this.transactions = transactions;
        this.jsonMapper = jsonMapper;
        this.properties = properties;
        this.meters = meters;
        this.clock = clock;

        Gauge.builder("payout.outbox.pending", this, relay -> relay.backlog == null ? Double.NaN : relay.backlog.pending())
                .description("Records committed and not yet accepted by the broker")
                .register(meters);
        Gauge.builder("payout.outbox.oldest", this, relay -> relay.backlog == null ? Double.NaN : relay.backlog.oldestSeconds())
                .description("Age of the oldest record the broker has not accepted")
                .baseUnit("seconds")
                .register(meters);
    }

    /** Publish now instead of at the next poll. Called after a commit, so it must never block. */
    public void wakeUp() {
        if (wakeUp.availablePermits() == 0) {
            wakeUp.release();
        }
    }

    private void run() {
        while (running) {
            try {
                while (running && publishBatch() == properties.batchSize()) {
                    // A full batch means there is probably another one behind it.
                }
                readBacklog();
                purgeWhenDue();
            } catch (RuntimeException failure) {
                backlog = null;
                log.error("Outbox relay pass failed; every unmarked record is still in the table", failure);
            }
            try {
                wakeUp.tryAcquire(properties.pollInterval().toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Publishes one batch inside one transaction.
     *
     * <p>The transaction stays open while the broker answers, on purpose: it is
     * what keeps another relay off these rows. The producer's own timeouts bound
     * how long that can last, and it costs one connection.
     *
     * @return how many records were published, or 0 when the broker refused any,
     *         so the caller waits for the next poll instead of hammering it
     */
    int publishBatch() {
        Integer published = transactions.execute(status -> {
            List<Pending> batch = takeBatch();
            if (batch.isEmpty()) {
                return 0;
            }
            List<Long> accepted = send(batch);
            if (!accepted.isEmpty()) {
                jdbcClient.sql(MARK_PUBLISHED).param("now", now()).param("ids", accepted).update();
            }
            return accepted.size() == batch.size() ? accepted.size() : 0;
        });
        return published == null ? 0 : published;
    }

    private List<Pending> takeBatch() {
        return jdbcClient.sql(TAKE_BATCH)
                .param("limit", properties.batchSize())
                .query((rs, row) -> {
                    ProducerRecord<String, String> record = new ProducerRecord<>(
                            rs.getString("topic"), rs.getString("record_key"), rs.getString("payload"));
                    jsonMapper.readValue(rs.getString("headers"), HEADERS).forEach((name, value) ->
                            record.headers().add(name, value.getBytes(StandardCharsets.UTF_8)));
                    return new Pending(rs.getLong("id"), record);
                })
                .list();
    }

    /** Sends the batch together, then waits for each answer. Returns the ids the broker accepted. */
    private List<Long> send(List<Pending> batch) {
        List<CompletableFuture<?>> answers = new ArrayList<>(batch.size());
        RuntimeException failure = null;
        for (Pending pending : batch) {
            try {
                answers.add(kafkaTemplate.send(pending.record()));
            } catch (RuntimeException refused) {
                // With no broker each send blocks for max.block.ms before it
                // throws. Trying the rest of the batch would hold the
                // transaction open for minutes to learn the same thing.
                failure = refused;
                break;
            }
        }

        List<Long> accepted = new ArrayList<>(answers.size());
        for (int i = 0; i < answers.size(); i++) {
            Pending pending = batch.get(i);
            try {
                answers.get(i).join();
                accepted.add(pending.id());
                count(pending.record().topic(), "published");
            } catch (RuntimeException refused) {
                failure = refused;
                count(pending.record().topic(), "failed");
            }
        }
        if (failure != null) {
            log.warn("Published {} of {} outbox records; the rest stay queued and are retried in {}",
                    accepted.size(), batch.size(), properties.pollInterval(), failure);
        }
        return accepted;
    }

    private void count(String topic, String result) {
        Counter.builder("payout.outbox.records")
                .description("Records relayed, by topic and whether the broker accepted them")
                .tag("topic", topic)
                .tag("result", result)
                .register(meters)
                .increment();
    }

    private void readBacklog() {
        backlog = jdbcClient.sql(BACKLOG)
                .param("now", now())
                .query((rs, row) -> new Backlog(rs.getLong("pending"), Math.max(0, rs.getDouble("oldest_seconds"))))
                .single();
    }

    private void purgeWhenDue() {
        Instant now = Instant.now(clock);
        if (now.isBefore(nextPurge)) {
            return;
        }
        // A short batch means nothing is left to delete until the next hour. A
        // full one leaves nextPurge alone, so the following pass carries on
        // without one long delete holding locks.
        if (purge() < PURGE_BATCH) {
            nextPurge = now.plus(PURGE_INTERVAL);
        }
    }

    int purge() {
        return jdbcClient.sql(PURGE)
                .param("before", now().minus(properties.retention()))
                .param("limit", PURGE_BATCH)
                .update();
    }

    private OffsetDateTime now() {
        return OffsetDateTime.ofInstant(Instant.now(clock), ZoneOffset.UTC);
    }

    // ------------------------------------------------------------------
    // Lifecycle
    // ------------------------------------------------------------------

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        thread = Thread.ofPlatform().name("outbox-relay").daemon().start(this::run);
    }

    /**
     * Lets the batch in flight finish. Interrupting it would be safe, since its
     * records are unmarked and would be sent again, but it would turn every
     * deploy into a handful of duplicates.
     */
    @Override
    public synchronized void stop() {
        running = false;
        wakeUp();
        if (thread == null) {
            return;
        }
        try {
            thread.join(STOP_TIMEOUT);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        thread = null;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return PHASE;
    }
}
