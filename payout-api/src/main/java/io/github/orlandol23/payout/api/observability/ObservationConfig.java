package io.github.orlandol23.payout.api.observability;

import io.micrometer.observation.ObservationPredicate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.observation.ServerRequestObservationContext;

@Configuration(proxyBeanMethods = false)
public class ObservationConfig {

    /**
     * Health probes are not traffic. One every few seconds would bury the
     * payouts in the trace list and pull the request latency towards the
     * latency of answering "UP".
     */
    @Bean
    ObservationPredicate ignoreActuatorRequests() {
        return (name, context) -> !(context instanceof ServerRequestObservationContext http
                && http.getCarrier() != null
                && http.getCarrier().getRequestURI().startsWith("/actuator"));
    }
}
