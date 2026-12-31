package io.github.orlandol23.payout.worker.reconciliation;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;

/**
 * Reconciles yesterday every night, and any day on request.
 *
 * <p>Every worker runs it. Two of them reach the same answer from the same two
 * tables and the second overwrites the first, which is cheaper than electing one.
 */
@Service
public class ReconciliationJob {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationJob.class);

    private static final int RECENT = 30;

    private static final String SAVE = """
            INSERT INTO reconciliations (day, ran_at, paid, confirmed, findings)
            VALUES (:day, :ranAt, :paid, :confirmed, :findings::jsonb)
            ON CONFLICT (day) DO UPDATE
               SET ran_at = excluded.ran_at, paid = excluded.paid,
                   confirmed = excluded.confirmed, findings = excluded.findings
            """;

    private static final String READ = """
            SELECT day, ran_at, paid, confirmed, findings FROM reconciliations ORDER BY day DESC LIMIT :limit
            """;

    private static final TypeReference<List<Finding>> FINDINGS = new TypeReference<>() { };

    private final Reconciliation reconciliation;
    private final JdbcClient jdbcClient;
    private final JsonMapper jsonMapper;
    private final Clock clock;

    /** Not a number until the first run: "nothing wrong" and "never looked" must not look alike. */
    private volatile double lastFindings = Double.NaN;

    public ReconciliationJob(JdbcClient jdbcClient, JsonMapper jsonMapper, Clock clock, MeterRegistry registry) {
        this.reconciliation = new Reconciliation(
                JdbcPaymentRecord.ledger(jdbcClient), JdbcPaymentRecord.simulatedProvider(jdbcClient), clock);
        this.jdbcClient = jdbcClient;
        this.jsonMapper = jsonMapper;
        this.clock = clock;
        Gauge.builder("payout.reconciliation.findings", this, job -> job.lastFindings)
                .description("Payouts the ledger and the provider disagreed on, in the last day reconciled")
                .register(registry);
    }

    /** Two hours into the next day, so that yesterday's retries have had time to finish. */
    @Scheduled(cron = "${payout.worker.reconciliation-cron:0 0 2 * * *}", zone = "UTC")
    void reconcileYesterday() {
        LocalDate yesterday = LocalDate.now(clock.withZone(ZoneOffset.UTC)).minusDays(1);
        try {
            reconcile(yesterday);
        } catch (RuntimeException failure) {
            lastFindings = Double.NaN;
            log.error("Could not reconcile {}. Nobody has checked that day until this runs again", yesterday, failure);
        }
    }

    public ReconciliationReport reconcile(LocalDate day) {
        ReconciliationReport report = reconciliation.of(day);
        jdbcClient.sql(SAVE)
                .param("day", report.day())
                .param("ranAt", OffsetDateTime.ofInstant(report.ranAt(), ZoneOffset.UTC))
                .param("paid", report.paid())
                .param("confirmed", report.confirmed())
                .param("findings", jsonMapper.writeValueAsString(report.findings()))
                .update();
        lastFindings = report.findings().size();
        if (report.findings().isEmpty()) {
            log.info("Reconciled {}: {} paid, {} confirmed, no differences", day, report.paid(), report.confirmed());
        } else {
            log.error("Reconciled {}: {} payout(s) the ledger and the provider disagree on: {}",
                    day, report.findings().size(), report.findings());
        }
        return report;
    }

    /** The most recent days, newest first. */
    public List<ReconciliationReport> recent() {
        return jdbcClient.sql(READ)
                .param("limit", RECENT)
                .query((rs, row) -> new ReconciliationReport(
                        rs.getObject("day", LocalDate.class),
                        rs.getObject("ran_at", OffsetDateTime.class).toInstant(),
                        rs.getInt("paid"),
                        rs.getInt("confirmed"),
                        jsonMapper.readValue(rs.getString("findings"), FINDINGS)))
                .list();
    }
}
