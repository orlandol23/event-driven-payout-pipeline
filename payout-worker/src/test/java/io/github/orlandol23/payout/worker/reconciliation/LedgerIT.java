package io.github.orlandol23.payout.worker.reconciliation;

import io.github.orlandol23.payout.worker.config.WorkerProperties;
import io.github.orlandol23.payout.worker.payout.ClaimedPayout;
import io.github.orlandol23.payout.worker.payout.DeadLetterReason;
import io.github.orlandol23.payout.worker.payout.JdbcPayoutClaimRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rules the database keeps, whatever the code does.
 *
 * <p>A ledger that is right because the application is careful is a log. What makes
 * it a ledger is that the wrong row is refused, so that is what is tested.
 */
@Testcontainers
@EnabledIf(value = "dockerIsAvailable", disabledReason = "Docker is required to start the PostgreSQL container")
class LedgerIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    private static final Path MIGRATIONS =
            Path.of("..", "payout-api", "src", "main", "resources", "db", "migration").toAbsolutePath().normalize();
    private static final Instant NOW = Instant.parse("2026-07-27T10:15:30Z");
    private static final LocalDate TODAY = LocalDate.parse("2026-07-27");
    private static final BigDecimal AMOUNT = new BigDecimal("125.5000");

    private static DriverManagerDataSource dataSource;
    private static JdbcTemplate jdbc;

    private final JdbcPayoutClaimRepository payouts = new JdbcPayoutClaimRepository(JdbcClient.create(dataSource),
            new WorkerProperties(5, Duration.ofMinutes(5), Duration.ofSeconds(5), List.of(Duration.ofMinutes(1)),
                    Duration.ofSeconds(15), true, 50));

    static boolean dockerIsAvailable() {
        return DockerClientFactory.instance().isDockerAvailable();
    }

    @BeforeAll
    static void migrate() {
        dataSource = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        jdbc = new JdbcTemplate(dataSource);
        migrations(dataSource, "latest");
    }

    @BeforeEach
    void emptyTheTables() {
        jdbc.execute("TRUNCATE TABLE payouts, outbox, payout_replays, ledger_transfers, reconciliations, "
                + "simulated_provider.calls");
    }

    @Test
    @DisplayName("confirming a payout moves its money from in flight to the provider, once")
    void confirmingPostsTheMovement() {
        ClaimedPayout claimed = claimedPayout();

        assertThat(payouts.confirm(claimed.id(), claimed.lockToken(), NOW)).isTrue();
        assertThat(payouts.confirm(claimed.id(), claimed.lockToken(), NOW)).isFalse();

        assertThat(kindsFor(claimed)).containsExactly("confirmed");
        assertThat(balance("provider:account")).isEqualByComparingTo(AMOUNT);
    }

    @Test
    @DisplayName("a worker that lost the lock changes neither the payout nor the ledger")
    void aSupersededWorkerPostsNothing() {
        ClaimedPayout claimed = claimedPayout();

        assertThat(payouts.confirm(claimed.id(), UUID.randomUUID(), NOW)).isFalse();
        assertThat(payouts.fail(claimed.id(), UUID.randomUUID(), DeadLetterReason.PERMANENT, "no", NOW)).isFalse();

        assertThat(kindsFor(claimed)).isEmpty();
    }

    @Test
    @DisplayName("giving up on a payout returns the money to the client")
    void failingReturnsTheMoney() {
        ClaimedPayout claimed = claimedPayout();

        assertThat(payouts.fail(claimed.id(), claimed.lockToken(), DeadLetterReason.PERMANENT, "no", NOW)).isTrue();

        assertThat(kindsFor(claimed)).containsExactly("failed");
        assertThat(balance("client:funds")).isEqualByComparingTo(AMOUNT);
    }

    @Test
    @DisplayName("a payout already booked as paid cannot be booked again, and its state does not change either")
    void thePaymentIsBookedOnce() {
        ClaimedPayout claimed = claimedPayout();
        post(claimed.id(), "confirmed", "payouts:in_flight", "provider:account");

        assertThatThrownBy(() -> payouts.confirm(claimed.id(), claimed.lockToken(), NOW))
                .isInstanceOf(DuplicateKeyException.class)
                .hasMessageContaining("ux_ledger_confirmed_once");

        assertThat(jdbc.queryForObject("SELECT status FROM payouts WHERE id = ?", String.class, claimed.id()))
                .isEqualTo("PROCESSING");
    }

    @Test
    @DisplayName("a posted transfer can be neither changed nor deleted")
    void theLedgerIsAppendOnly() {
        post(claimedPayout().id(), "accepted", "client:funds", "payouts:in_flight");

        assertThatThrownBy(() -> jdbc.update("UPDATE ledger_transfers SET amount = 1")).hasMessageContaining("append-only");
        assertThatThrownBy(() -> jdbc.update("DELETE FROM ledger_transfers")).hasMessageContaining("append-only");
    }

    @Test
    @DisplayName("a movement between accounts that its kind does not name is refused")
    void onlyKnownMovementsArePosted() {
        UUID payoutId = claimedPayout().id();

        assertThatThrownBy(() -> post(payoutId, "confirmed", "client:funds", "provider:account"))
                .hasMessageContaining("ck_ledger_movement");
    }

    @Test
    @DisplayName("payouts older than the ledger get the movements their state implies")
    void theMigrationBooksTheHistory() {
        jdbc.execute("DROP DATABASE IF EXISTS before_the_ledger");
        jdbc.execute("CREATE DATABASE before_the_ledger");
        var old = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl().replace("/" + POSTGRES.getDatabaseName(), "/before_the_ledger"),
                POSTGRES.getUsername(), POSTGRES.getPassword());
        migrations(old, "7");
        JdbcTemplate oldJdbc = new JdbcTemplate(old);
        for (String status : List.of("PENDING", "CONFIRMED", "FAILED")) {
            oldJdbc.update("""
                    INSERT INTO payouts (id, amount, currency, status, correlation_id, attempts, created_at, updated_at)
                    VALUES (gen_random_uuid(), 10, 'BRL', ?, 'corr-abc-123', 1, now(), now())
                    """, status);
        }

        migrations(old, "latest");

        assertThat(oldJdbc.queryForList("SELECT kind FROM ledger_transfers ORDER BY id", String.class))
                .containsExactly("accepted", "accepted", "accepted", "confirmed", "failed");
        assertThat(oldJdbc.queryForObject(
                "SELECT balance FROM ledger_balances WHERE account = 'payouts:in_flight'", BigDecimal.class))
                .as("the one still open").isEqualByComparingTo("10");
    }

    @Test
    @DisplayName("a day's reconciliation finds what the ledger missed, keeps it, and is replaced by the next run")
    void reconcilesAgainstTheProvider() {
        ClaimedPayout claimed = claimedPayout();
        jdbc.update("""
                INSERT INTO simulated_provider.calls (payout_id, amount, currency, outcome, called_at)
                VALUES (?, ?, 'BRL', 'paid', ?)
                """, claimed.id(), AMOUNT, at(NOW));
        ReconciliationJob job = new ReconciliationJob(JdbcClient.create(dataSource),
                JsonMapper.builder().build(), Clock.fixed(NOW, ZoneOffset.UTC), new SimpleMeterRegistry());

        job.reconcile(TODAY);
        assertThat(job.recent()).singleElement().satisfies(report -> {
            assertThat(report.day()).isEqualTo(TODAY);
            assertThat(report.findings()).singleElement().satisfies(finding -> {
                assertThat(finding.kind()).isEqualTo(Finding.Kind.PAID_NOT_CONFIRMED);
                assertThat(finding.payoutId()).isEqualTo(claimed.id());
                assertThat(finding.theirs().amount()).isEqualByComparingTo(AMOUNT);
            });
        });

        payouts.confirm(claimed.id(), claimed.lockToken(), NOW);
        job.reconcile(TODAY);
        assertThat(job.recent()).singleElement()
                .satisfies(report -> assertThat(report.findings()).isEmpty());
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private static void migrations(DriverManagerDataSource target, String version) {
        Flyway.configure().dataSource(target).locations("filesystem:" + MIGRATIONS).target(version).load().migrate();
    }

    private ClaimedPayout claimedPayout() {
        UUID payoutId = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO payouts (id, amount, currency, status, correlation_id, attempts, created_at, updated_at)
                VALUES (?, ?, 'BRL', 'PENDING', 'corr-abc-123', 0, ?, ?)
                """, payoutId, AMOUNT, at(NOW), at(NOW));
        return payouts.claim(payoutId, NOW).orElseThrow();
    }

    private static void post(UUID payoutId, String kind, String debit, String credit) {
        jdbc.update("""
                INSERT INTO ledger_transfers (payout_id, kind, debit_account, credit_account, amount, currency, posted_at)
                VALUES (?, ?, ?, ?, ?, 'BRL', ?)
                """, payoutId, kind, debit, credit, AMOUNT, at(NOW));
    }

    private static List<String> kindsFor(ClaimedPayout payout) {
        return jdbc.queryForList("SELECT kind FROM ledger_transfers WHERE payout_id = ? ORDER BY id",
                String.class, payout.id());
    }

    private static BigDecimal balance(String account) {
        return jdbc.queryForObject("SELECT balance FROM ledger_balances WHERE account = ? AND currency = 'BRL'",
                BigDecimal.class, account);
    }

    private static OffsetDateTime at(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
}
