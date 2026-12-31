package io.github.orlandol23.payout.worker.recovery;

import io.github.orlandol23.payout.contracts.PayoutTopics;
import io.github.orlandol23.payout.worker.payout.ClaimedPayout;
import io.github.orlandol23.payout.worker.payout.DeadLetterReason;
import io.github.orlandol23.payout.worker.payout.PayoutClaimRepository;
import io.github.orlandol23.payout.worker.settlement.SettlementGateway;
import io.github.orlandol23.payout.worker.settlement.SettlementInstruction;
import io.github.orlandol23.payout.worker.settlement.SettlementRejectedException;
import io.github.orlandol23.payout.worker.settlement.SettlementUnavailableException;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Kill a worker at every step it takes, and see what the next one finds.
 *
 * <p>A payout passes through five moments where a process can disappear: after
 * the claim, during the provider call, after it, while recording a failure, and
 * after recording a success but before acknowledging the event. Each has a test
 * here that dies at exactly that point, lets another worker recover, and counts
 * what the provider saw.
 *
 * <p>A crash is an {@link Error} that no production code catches, so every
 * statement after it simply never runs, as in a process that was killed. The
 * provider and the database outlive it, as they would.
 *
 * <p>{@code docs/FAILURES.md} links to these tests by name.
 */
@Testcontainers
@EnabledIf(value = "dockerIsAvailable", disabledReason = "Docker is required to start the PostgreSQL container")
class CrashRecoveryIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    private static final Path MIGRATIONS =
            Path.of("..", "payout-api", "src", "main", "resources", "db", "migration").toAbsolutePath().normalize();

    private static final BigDecimal AMOUNT = new BigDecimal("125.5000");

    private static DataSource dataSource;
    private static JdbcTemplate jdbc;

    static boolean dockerIsAvailable() {
        return DockerClientFactory.instance().isDockerAvailable();
    }

    @BeforeAll
    static void migrate() {
        dataSource = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        jdbc = new JdbcTemplate(dataSource);
        Flyway.configure().dataSource(dataSource).locations("filesystem:" + MIGRATIONS).load().migrate();
    }

    private final Time time = new Time(Instant.parse("2026-07-27T10:15:30Z"));
    private final Provider provider = new Provider();

    @BeforeEach
    void emptyTheTables() {
        jdbc.execute("TRUNCATE TABLE payouts, outbox, payout_replays, ledger_transfers");
    }

    /** Whatever died on the way, a payout that is over has no money left in flight. */
    @AfterEach
    void theLedgerIsSettled() {
        assertThat(jdbc.queryForList(
                "SELECT balance FROM ledger_balances WHERE account = 'payouts:in_flight'", BigDecimal.class))
                .singleElement(InstanceOfAssertFactories.BIG_DECIMAL)
                .isZero();
    }

    @Test
    @DisplayName("dies after claiming, before asking the provider: the payout is settled once, by the next worker")
    void diesAfterClaimingBeforeAskingTheProvider() {
        UUID payout = acceptedPayout();
        WorkerProcess dying = new WorkerProcess(dataSource, provider, time,
                table -> new DiesAt(table, Step.RENEWING_THE_LOCK), outbox -> outbox);

        assertThatThrownBy(() -> dying.receives(payout)).isInstanceOf(Killed.class);
        assertThat(statusOf(payout)).isEqualTo("PROCESSING");

        anotherWorkerRecovers();

        assertThat(statusOf(payout)).isEqualTo("CONFIRMED");
        assertThat(provider.calls).containsExactly(payout);
        assertThat(provider.paid).containsExactly(payout);
    }

    @Test
    @DisplayName("dies after the provider paid, before recording it: the provider is asked twice and pays once")
    void diesAfterTheProviderPaidBeforeRecordingIt() {
        UUID payout = acceptedPayout();
        WorkerProcess dying = new WorkerProcess(dataSource, provider, time,
                table -> new DiesAt(table, Step.CONFIRMING), outbox -> outbox);

        assertThatThrownBy(() -> dying.receives(payout)).isInstanceOf(Killed.class);
        assertThat(statusOf(payout)).as("the money moved and the row does not know").isEqualTo("PROCESSING");

        anotherWorkerRecovers();

        assertThat(statusOf(payout)).isEqualTo("CONFIRMED");
        assertThat(provider.calls).as("at least once").containsExactly(payout, payout);
        assertThat(provider.paid).as("exactly one effect").containsExactly(payout);
    }

    @Test
    @DisplayName("dies while recording a rejection: neither the failure nor its dead letter exists, then both do, once")
    void diesWhileRecordingAFailure() {
        UUID payout = acceptedPayout();
        provider.answer = () -> new SettlementRejectedException("account closed");
        WorkerProcess dying = new WorkerProcess(dataSource, provider, time, table -> table,
                outbox -> record -> {
                    outbox.append(record);
                    throw new Killed();
                });

        assertThatThrownBy(() -> dying.receives(payout)).isInstanceOf(Killed.class);
        assertThat(statusOf(payout)).isEqualTo("PROCESSING");
        assertThat(deadLetters()).isEmpty();

        anotherWorkerRecovers();

        assertThat(statusOf(payout)).isEqualTo("FAILED");
        assertThat(deadLetters()).containsExactly(payout.toString());
    }

    @Test
    @DisplayName("dies after recording the payment, before acknowledging the event: the redelivery does nothing")
    void diesAfterRecordingBeforeAcknowledging() {
        UUID payout = acceptedPayout();
        new WorkerProcess(dataSource, provider, time).receives(payout);

        boolean workedAgain = new WorkerProcess(dataSource, provider, time).receives(payout);

        assertThat(workedAgain).isFalse();
        assertThat(statusOf(payout)).isEqualTo("CONFIRMED");
        assertThat(provider.calls).containsExactly(payout);
    }

    @Test
    @DisplayName("dies again and again on one payout: it still ends confirmed and paid once")
    void survivesOneCrashAfterAnother() {
        UUID payout = acceptedPayout();
        for (Step step : List.of(Step.RENEWING_THE_LOCK, Step.CONFIRMING, Step.CONFIRMING, Step.RENEWING_THE_LOCK)) {
            WorkerProcess dying = new WorkerProcess(dataSource, provider, time,
                    table -> new DiesAt(table, step), outbox -> outbox);
            assertThatThrownBy(() -> dying.receives(payout)).isInstanceOf(Killed.class);
            time.passes(WorkerProcess.STALE_LOCK.plusSeconds(1));
        }

        new WorkerProcess(dataSource, provider, time).scans();

        assertThat(statusOf(payout)).isEqualTo("CONFIRMED");
        assertThat(attemptsOf(payout)).isEqualTo(WorkerProcess.MAX_ATTEMPTS);
        assertThat(provider.paid).containsExactly(payout);
    }

    /**
     * The one case the pipeline cannot settle alone, and why a replay keeps the
     * payout id. The row ends up {@code FAILED} although the money moved, because
     * asking the provider again would be an attempt past the limit. The operator
     * replays it, the provider recognises the id, and the row learns the truth.
     */
    @Test
    @DisplayName("dies on the last attempt after the provider paid: a replay finds the payment instead of making another")
    void aPayoutPaidOnItsLastAttemptIsHealedByAReplay() {
        UUID payout = acceptedPayout();
        provider.answer = () -> new SettlementUnavailableException("provider is down");
        for (int attempt = 1; attempt < WorkerProcess.MAX_ATTEMPTS; attempt++) {
            new WorkerProcess(dataSource, provider, time).scans();
            time.passes(Duration.ofMinutes(1));
        }
        provider.answer = null;
        WorkerProcess dying = new WorkerProcess(dataSource, provider, time,
                table -> new DiesAt(table, Step.CONFIRMING), outbox -> outbox);
        assertThatThrownBy(() -> dying.receives(payout)).isInstanceOf(Killed.class);
        anotherWorkerRecovers();
        assertThat(statusOf(payout)).as("out of attempts, although it was paid").isEqualTo("FAILED");
        assertThat(provider.paid).containsExactly(payout);

        WorkerProcess next = new WorkerProcess(dataSource, provider, time);
        assertThat(next.replays(payout)).isEqualTo(DeadLetterReplay.Result.QUEUED);
        next.receives(payout);

        assertThat(statusOf(payout)).isEqualTo("CONFIRMED");
        assertThat(provider.paid).as("still one payment").containsExactly(payout);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    /** Nothing happens until the dead worker's lock goes stale. That wait is the recovery time. */
    private void anotherWorkerRecovers() {
        WorkerProcess next = new WorkerProcess(dataSource, provider, time);
        time.passes(WorkerProcess.STALE_LOCK.minusSeconds(1));
        next.scans();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM payouts WHERE status = 'PROCESSING'", Integer.class))
                .as("a lock that is not stale yet is respected")
                .isEqualTo(1);
        time.passes(Duration.ofSeconds(2));
        next.scans();
    }

    private UUID acceptedPayout() {
        UUID payoutId = UUID.randomUUID();
        OffsetDateTime now = OffsetDateTime.ofInstant(time.instant(), ZoneOffset.UTC);
        jdbc.update("""
                INSERT INTO payouts (id, amount, currency, status, correlation_id, attempts, created_at, updated_at)
                VALUES (?, ?, 'BRL', 'PENDING', 'corr-abc-123', 0, ?, ?)
                """, payoutId, AMOUNT, now, now);
        jdbc.update("""
                INSERT INTO ledger_transfers (payout_id, kind, debit_account, credit_account, amount, currency, posted_at)
                VALUES (?, 'accepted', 'client:funds', 'payouts:in_flight', ?, 'BRL', ?)
                """, payoutId, AMOUNT, now);
        return payoutId;
    }

    private String statusOf(UUID payoutId) {
        return jdbc.queryForObject("SELECT status FROM payouts WHERE id = ?", String.class, payoutId);
    }

    private int attemptsOf(UUID payoutId) {
        return jdbc.queryForObject("SELECT attempts FROM payouts WHERE id = ?", Integer.class, payoutId);
    }

    private List<String> deadLetters() {
        return jdbc.queryForList("SELECT record_key FROM outbox WHERE topic = ?", String.class,
                PayoutTopics.PAYOUT_REQUESTED_DLT);
    }

    /** The process is gone. An {@code Error}, so nothing in the pipeline handles it. */
    private static final class Killed extends Error {
    }

    private enum Step { RENEWING_THE_LOCK, CONFIRMING }

    /** The production statements, except that the process dies instead of running one of them. */
    private record DiesAt(PayoutClaimRepository table, Step step) implements PayoutClaimRepository {

        private void dieIf(Step reached) {
            if (step == reached) {
                throw new Killed();
            }
        }

        @Override
        public boolean renewLock(UUID payoutId, UUID lockToken, Instant now) {
            dieIf(Step.RENEWING_THE_LOCK);
            return table.renewLock(payoutId, lockToken, now);
        }

        @Override
        public boolean confirm(UUID payoutId, UUID lockToken, Instant now) {
            dieIf(Step.CONFIRMING);
            return table.confirm(payoutId, lockToken, now);
        }

        @Override
        public Optional<ClaimedPayout> claim(UUID payoutId, Instant now) {
            return table.claim(payoutId, now);
        }

        @Override
        public List<ClaimedPayout> claimDue(int limit, Instant now) {
            return table.claimDue(limit, now);
        }

        @Override
        public boolean scheduleRetry(UUID payoutId, UUID lockToken, Instant nextAttemptAt, String lastError, Instant now) {
            return table.scheduleRetry(payoutId, lockToken, nextAttemptAt, lastError, now);
        }

        @Override
        public boolean release(UUID payoutId, UUID lockToken, Instant now) {
            return table.release(payoutId, lockToken, now);
        }

        @Override
        public boolean fail(UUID payoutId, UUID lockToken, DeadLetterReason reason, String lastError, Instant now) {
            return table.fail(payoutId, lockToken, reason, lastError, now);
        }
    }

    /** A provider that keeps its promise: one payment per payout id, however often it is asked. */
    private static final class Provider implements SettlementGateway {

        private final List<UUID> calls = new ArrayList<>();
        private final Set<UUID> paid = new HashSet<>();
        private java.util.function.Supplier<RuntimeException> answer;

        @Override
        public void settle(SettlementInstruction instruction) {
            calls.add(instruction.payoutId());
            if (answer != null) {
                throw answer.get();
            }
            paid.add(instruction.payoutId());
        }
    }

    /** A clock the test moves, so five minutes of stale lock take no time at all. */
    private static final class Time extends Clock {

        private Instant now;

        private Time(Instant start) {
            this.now = start;
        }

        private void passes(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }
}
