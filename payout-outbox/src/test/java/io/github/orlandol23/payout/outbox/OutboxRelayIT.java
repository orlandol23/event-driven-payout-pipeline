package io.github.orlandol23.payout.outbox;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionOperations;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The outbox against a real PostgreSQL and a real broker.
 *
 * <p>Most tests drive {@code publishBatch} by hand, so a crash or a refusal can
 * be placed at an exact point. The relay's own thread is off except in the one
 * test that is about it.
 */
@SpringBootTest(classes = OutboxRelayIT.OutboxOnly.class, properties = {
        "payout.outbox.relay-enabled=false",
        "spring.flyway.enabled=false",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer"
})
@Testcontainers
@EmbeddedKafka(partitions = 1, topics = OutboxRelayIT.TOPIC)
@EnabledIf(value = "dockerIsAvailable", disabledReason = "Docker is required to start the PostgreSQL container")
class OutboxRelayIT {

    static final String TOPIC = "outbox.relay.it";

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(OutboxConfiguration.class)
    static class OutboxOnly {

        @Bean
        Clock clock() {
            return Clock.systemUTC();
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @Container
    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    /** The API's migrations, applied from source rather than copied. */
    private static final Path MIGRATIONS =
            Path.of("..", "payout-api", "src", "main", "resources", "db", "migration").toAbsolutePath().normalize();

    static boolean dockerIsAvailable() {
        return DockerClientFactory.instance().isDockerAvailable();
    }

    @BeforeAll
    static void migrate() {
        Flyway.configure()
                .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("filesystem:" + MIGRATIONS)
                .load()
                .migrate();
    }

    @Autowired
    private Outbox outbox;
    @Autowired
    private JdbcClient jdbcClient;
    @Autowired
    private JdbcTemplate jdbcTemplate;
    @Autowired
    private TransactionOperations transactions;
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private EmbeddedKafkaBroker broker;

    private Consumer<String, String> consumer;

    @BeforeEach
    void emptyTheTableAndSubscribe() {
        jdbcTemplate.execute("TRUNCATE TABLE outbox");
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "outbox-relay-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer())
                .createConsumer();
        broker.consumeFromAnEmbeddedTopic(consumer, true, TOPIC);
    }

    @AfterEach
    void unsubscribe() {
        consumer.close();
    }

    @Test
    @DisplayName("a committed record reaches the topic with its key, body and headers, and is marked")
    void publishesWhatWasCommitted() {
        append("payout-1");

        assertThat(relay(kafkaTemplate, transactions).publishBatch()).isEqualTo(1);

        ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(consumer, TOPIC, Duration.ofSeconds(20));
        assertThat(record.key()).isEqualTo("payout-1");
        assertThat(record.value()).isEqualTo("{\"amount\":125.5000}");
        assertThat(new String(record.headers().lastHeader("X-Correlation-Id").value(), StandardCharsets.UTF_8))
                .isEqualTo("corr-1");
        assertThat(unpublished()).isZero();
    }

    @Test
    @DisplayName("a rolled back transaction leaves nothing to publish")
    void aRollbackTakesTheRecordWithIt() {
        assertThatThrownBy(() -> transactions.executeWithoutResult(status -> {
            outbox.append(record("payout-1"));
            throw new IllegalStateException("the state change failed");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(relay(kafkaTemplate, transactions).publishBatch()).isZero();
        assertThat(rows()).isZero();
    }

    @Test
    @DisplayName("writing outside a transaction is refused, because it would commit the record on its own")
    void refusesToWriteWithoutATransaction() {
        assertThatThrownBy(() -> outbox.append(record("payout-1")))
                .isInstanceOf(IllegalTransactionStateException.class);
        assertThat(rows()).isZero();
    }

    @Test
    @DisplayName("a broker outage loses nothing: the record stays queued and the next pass delivers it")
    @SuppressWarnings("unchecked")
    void aRefusedRecordStaysQueued() {
        append("payout-1");
        KafkaTemplate<String, String> down = mock(KafkaTemplate.class);
        when(down.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new KafkaException("no broker available")));

        assertThat(relay(down, transactions).publishBatch()).isZero();
        assertThat(unpublished()).isEqualTo(1);

        assertThat(relay(kafkaTemplate, transactions).publishBatch()).isEqualTo(1);
        assertThat(consumedKeys(1)).containsExactly("payout-1");
    }

    @Test
    @DisplayName("the first refusal ends the batch, so a dead broker is not asked a hundred times")
    @SuppressWarnings("unchecked")
    void stopsAtTheFirstRefusal() {
        append("payout-1");
        append("payout-2");
        append("payout-3");
        KafkaTemplate<String, String> down = mock(KafkaTemplate.class);
        when(down.send(any(ProducerRecord.class))).thenThrow(new KafkaException("timed out waiting for metadata"));

        assertThat(relay(down, transactions).publishBatch()).isZero();

        verify(down, times(1)).send(any(ProducerRecord.class));
        assertThat(unpublished()).isEqualTo(3);
    }

    /**
     * The one moment where the outbox chooses. The broker has the record and the
     * process dies before the row says so.
     */
    @Test
    @DisplayName("a crash after sending and before marking publishes again, and never loses the record")
    void aCrashBeforeMarkingRepeatsRatherThanLoses() {
        append("payout-1");

        assertThatThrownBy(() -> relay(kafkaTemplate, new DiesBeforeCommit(transactions)).publishBatch())
                .isInstanceOf(SimulatedCrash.class);
        assertThat(unpublished()).as("the mark was rolled back with the crash").isEqualTo(1);

        assertThat(relay(kafkaTemplate, transactions).publishBatch()).isEqualTo(1);
        assertThat(consumedKeys(2))
                .as("at least once: a duplicate, which the worker's claim turns into a no-op")
                .containsExactly("payout-1", "payout-1");
    }

    @Test
    @DisplayName("two relays share a backlog without publishing any record twice")
    void concurrentRelaysDivideTheWork() throws Exception {
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            append("payout-" + i);
            expected.add("payout-" + i);
        }

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            List<Future<?>> relays = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                OutboxRelay relay = relay(kafkaTemplate, transactions);
                relays.add(executor.submit(() -> {
                    while (unpublished() > 0) {
                        relay.publishBatch();
                    }
                }));
            }
            for (Future<?> relay : relays) {
                relay.get();
            }
        }

        assertThat(consumedKeys(40)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(2)).count()).isZero();
    }

    @Test
    @DisplayName("the running relay publishes on commit, long before its poll interval")
    void theRelayIsWokenByTheCommit() {
        OutboxRelay relay = new OutboxRelay(jdbcClient, kafkaTemplate, transactions, JsonMapper.builder().build(),
                new OutboxProperties(true, Duration.ofMinutes(10), 10, Duration.ofDays(7)),
                new SimpleMeterRegistry(), Clock.systemUTC());
        Outbox wired = new JdbcOutbox(jdbcClient, JsonMapper.builder().build(),
                new CurrentTrace(noTracer()), Clock.systemUTC(), relay::wakeUp);
        relay.start();
        try {
            // Let the first pass find an empty table and go to sleep for ten minutes.
            await().pollDelay(Duration.ofMillis(500)).until(relay::isRunning);

            transactions.executeWithoutResult(status -> wired.append(record("payout-1")));

            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(unpublished()).isZero());
            assertThat(rows()).isEqualTo(1);
        } finally {
            relay.stop();
        }
        assertThat(relay.isRunning()).isFalse();
    }

    @Test
    @DisplayName("retention deletes what was published long ago and never what is still waiting")
    void purgesOnlyWhatWasPublished() {
        append("old and published");
        append("old and waiting");
        jdbcTemplate.update("UPDATE outbox SET created_at = created_at - INTERVAL '30 days'");
        jdbcTemplate.update("UPDATE outbox SET published_at = created_at WHERE record_key = 'old and published'");

        assertThat(relay(kafkaTemplate, transactions).purge()).isEqualTo(1);

        assertThat(jdbcTemplate.queryForList("SELECT record_key FROM outbox", String.class))
                .containsExactly("old and waiting");
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private static final class SimulatedCrash extends Error {
    }

    /** Runs the work and dies before the commit, so everything it wrote rolls back. */
    private record DiesBeforeCommit(TransactionOperations delegate) implements TransactionOperations {

        @Override
        public <T> T execute(TransactionCallback<T> action) {
            return delegate.execute((TransactionStatus status) -> {
                action.doInTransaction(status);
                throw new SimulatedCrash();
            });
        }
    }

    private OutboxRelay relay(KafkaTemplate<String, String> kafka, TransactionOperations transactions) {
        return new OutboxRelay(jdbcClient, kafka, transactions, JsonMapper.builder().build(),
                new OutboxProperties(true, Duration.ofSeconds(1), 10, Duration.ofDays(7)),
                new SimpleMeterRegistry(), Clock.systemUTC());
    }

    private void append(String key) {
        transactions.executeWithoutResult(status -> outbox.append(record(key)));
    }

    private static OutboxRecord record(String key) {
        return new OutboxRecord(TOPIC, key, "{\"amount\":125.5000}", Map.of("X-Correlation-Id", "corr-1"));
    }

    private List<String> consumedKeys(int count) {
        List<String> keys = new ArrayList<>();
        KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(20), count).forEach(record -> keys.add(record.key()));
        return keys;
    }

    private int rows() {
        return jdbcTemplate.queryForObject("SELECT count(*) FROM outbox", Integer.class);
    }

    private int unpublished() {
        return jdbcTemplate.queryForObject("SELECT count(*) FROM outbox WHERE published_at IS NULL", Integer.class);
    }

    private static org.springframework.beans.factory.ObjectProvider<io.micrometer.tracing.Tracer> noTracer() {
        return new org.springframework.beans.factory.support.StaticListableBeanFactory()
                .getBeanProvider(io.micrometer.tracing.Tracer.class);
    }
}
