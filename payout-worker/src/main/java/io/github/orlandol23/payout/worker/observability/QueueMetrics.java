package io.github.orlandol23.payout.worker.observability;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.function.ToDoubleFunction;

/**
 * The state of the queue, read from the table that is the queue.
 *
 * <p>Consumer group lag would be the obvious metric and the wrong one. Kafka is a
 * latency optimisation here, so a topic with no lag says nothing about a retry
 * that never ran or a row whose event was lost. The age of the oldest payout that
 * is due and still unclaimed says all of it in one number: near zero when the
 * pipeline is healthy, and climbing the moment nobody is doing the work.
 *
 * <p>Refreshed on a schedule rather than queried by the gauge, so a slow database
 * delays a data point and never the metrics exporter. Every worker reports the
 * same table, which is why the dashboard takes the {@code max} and not the sum.
 *
 * <p>Tied to {@code poll-enabled} because that is the switch that says whether
 * this process may touch the database on its own.
 */
@Component
@ConditionalOnProperty(name = "payout.worker.poll-enabled", havingValue = "true", matchIfMissing = true)
public class QueueMetrics {

    private static final Logger log = LoggerFactory.getLogger(QueueMetrics.class);

    /** Served by the partial index on claimable rows, so it stays cheap as settled payouts pile up. */
    private static final String SNAPSHOT = """
            SELECT count(*) FILTER (WHERE status = 'PENDING')    AS pending,
                   count(*) FILTER (WHERE status = 'PROCESSING') AS processing,
                   COALESCE(EXTRACT(EPOCH FROM CAST(:now AS timestamptz)
                       - min(COALESCE(next_attempt_at, created_at)) FILTER (
                             WHERE status = 'PENDING'
                               AND (next_attempt_at IS NULL OR next_attempt_at <= :now))), 0) AS oldest_due_seconds
              FROM payouts
             WHERE status IN ('PENDING', 'PROCESSING')
            """;

    record Snapshot(long pending, long processing, double oldestDueSeconds) {
    }

    private final JdbcClient jdbcClient;
    private final Clock clock;

    /** Null until the first read and after a failed one: no data beats a stale number that looks fine. */
    private volatile Snapshot latest;

    public QueueMetrics(JdbcClient jdbcClient, Clock clock, MeterRegistry registry) {
        this.jdbcClient = jdbcClient;
        this.clock = clock;
        depth(registry, "pending", Snapshot::pending);
        depth(registry, "processing", Snapshot::processing);
        Gauge.builder("payout.queue.oldest.due", this, metrics -> metrics.read(Snapshot::oldestDueSeconds))
                .description("How long the oldest payout that is due has been waiting for a worker")
                .baseUnit("seconds")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${payout.worker.queue-metrics-interval:5s}")
    public void refresh() {
        try {
            latest = jdbcClient.sql(SNAPSHOT)
                    .param("now", OffsetDateTime.ofInstant(Instant.now(clock), ZoneOffset.UTC))
                    .query((rs, row) -> new Snapshot(
                            rs.getLong("pending"),
                            rs.getLong("processing"),
                            Math.max(0, rs.getDouble("oldest_due_seconds"))))
                    .single();
        } catch (RuntimeException failure) {
            latest = null;
            log.warn("Could not read the queue for metrics; reporting no data until the next read", failure);
        }
    }

    private void depth(MeterRegistry registry, String status, ToDoubleFunction<Snapshot> value) {
        Gauge.builder("payout.queue.depth", this, metrics -> metrics.read(value))
                .description("Unfinished payouts in the table, by status")
                .tag("status", status)
                .register(registry);
    }

    private double read(ToDoubleFunction<Snapshot> value) {
        Snapshot snapshot = latest;
        return snapshot == null ? Double.NaN : value.applyAsDouble(snapshot);
    }
}
