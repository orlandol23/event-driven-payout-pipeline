package io.github.orlandol23.payout.worker.settlement;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The provider's promise, one payment per payout id, kept by a real index. */
@Testcontainers
@EnabledIf(value = "dockerIsAvailable", disabledReason = "Docker is required to start the PostgreSQL container")
class JdbcProviderBooksIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    private static final Path MIGRATIONS =
            Path.of("..", "payout-api", "src", "main", "resources", "db", "migration").toAbsolutePath().normalize();

    private static JdbcClient jdbcClient;

    private final SettlementInstruction instruction =
            new SettlementInstruction(UUID.randomUUID(), new BigDecimal("10.7700"), "BRL", "corr-abc-123");

    static boolean dockerIsAvailable() {
        return DockerClientFactory.instance().isDockerAvailable();
    }

    @BeforeAll
    static void migrate() {
        var dataSource = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(dataSource).locations("filesystem:" + MIGRATIONS).load().migrate();
        jdbcClient = JdbcClient.create(dataSource);
    }

    @Test
    @DisplayName("ten simultaneous calls for one payout are one payment and nine repetitions")
    void simultaneousCallsPayOnce() throws Exception {
        ProviderBooks books = new JdbcProviderBooks(jdbcClient, Clock.systemUTC());
        CountDownLatch together = new CountDownLatch(1);

        List<Boolean> paid = new ArrayList<>();
        try (var executor = Executors.newFixedThreadPool(10)) {
            List<Future<Boolean>> calls = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                calls.add(executor.submit(() -> {
                    together.await();
                    return books.pay(instruction);
                }));
            }
            together.countDown();
            for (Future<Boolean> call : calls) {
                paid.add(call.get());
            }
        }

        assertThat(paid).containsOnlyOnce(true);
        assertThat(outcomes()).hasSize(10).containsOnlyOnce("paid").contains("repeated");
    }

    @Test
    @DisplayName("a payment whose answer was lost is remembered by the provider after a restart")
    void remembersAcrossARestart() {
        assertThatThrownBy(() -> freshGateway().settle(instruction)).isInstanceOf(TransientSettlementException.class);

        assertThatCode(() -> freshGateway().settle(instruction)).doesNotThrowAnyException();

        assertThat(outcomes()).containsExactly("paid", "repeated");
    }

    /** Nothing in memory from the one before, as after a restart. */
    private static SimulatedSettlementGateway freshGateway() {
        return new SimulatedSettlementGateway(new SettlementProperties(Duration.ZERO, 13, 66, 77, "XTS"),
                new JdbcProviderBooks(jdbcClient, Clock.systemUTC()));
    }

    private List<String> outcomes() {
        return jdbcClient.sql("SELECT outcome FROM simulated_provider.calls WHERE payout_id = :id ORDER BY id")
                .param("id", instruction.payoutId())
                .query(String.class)
                .list();
    }
}
