package io.github.orlandol23.payout.outbox;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.tracing.Tracer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionOperations;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;

/**
 * Imported by name from each service rather than discovered on the classpath, so
 * a reader of either main class sees that it writes to and drains an outbox.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxConfiguration {

    @Bean
    CurrentTrace currentTrace(ObjectProvider<Tracer> tracer) {
        return new CurrentTrace(tracer);
    }

    @Bean
    Outbox outbox(JdbcClient jdbcClient,
                  JsonMapper jsonMapper,
                  CurrentTrace currentTrace,
                  Clock clock,
                  ObjectProvider<OutboxRelay> relay) {
        return new JdbcOutbox(jdbcClient, jsonMapper, currentTrace, clock,
                () -> relay.ifAvailable(OutboxRelay::wakeUp));
    }

    @Bean
    @ConditionalOnProperty(name = "payout.outbox.relay-enabled", havingValue = "true", matchIfMissing = true)
    OutboxRelay outboxRelay(JdbcClient jdbcClient,
                            KafkaTemplate<String, String> kafkaTemplate,
                            TransactionOperations transactions,
                            JsonMapper jsonMapper,
                            OutboxProperties properties,
                            MeterRegistry meters,
                            Clock clock) {
        return new OutboxRelay(jdbcClient, kafkaTemplate, transactions, jsonMapper, properties, meters, clock);
    }
}
