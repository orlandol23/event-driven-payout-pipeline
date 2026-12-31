package io.github.orlandol23.payout.worker.config;

import io.github.orlandol23.payout.outbox.OutboxConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * This service writes to the outbox and relays from it.
 *
 * <p>Here and not on the main class: annotations there also apply to test slices,
 * and a web slice has no database to give an outbox.
 */
@Configuration(proxyBeanMethods = false)
@Import(OutboxConfiguration.class)
public class OutboxConfig {
}
