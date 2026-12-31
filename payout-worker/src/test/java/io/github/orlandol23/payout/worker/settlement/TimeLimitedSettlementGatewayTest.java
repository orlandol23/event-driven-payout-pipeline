package io.github.orlandol23.payout.worker.settlement;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.MDC;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TimeLimitedSettlementGatewayTest {

    private static final SettlementInstruction INSTRUCTION =
            new SettlementInstruction(UUID.randomUUID(), new BigDecimal("125.5000"), "BRL", "corr-abc-123");

    @Test
    @Timeout(10)
    @DisplayName("a provider that never answers costs one timeout, and the attempt counts as transient")
    void aHangingProviderIsTransient() throws InterruptedException {
        CountDownLatch interrupted = new CountDownLatch(1);
        SettlementGateway hangs = instruction -> {
            try {
                Thread.sleep(Duration.ofMinutes(5));
            } catch (InterruptedException cancelled) {
                interrupted.countDown();
            }
        };

        try (var gateway = new TimeLimitedSettlementGateway(hangs, Duration.ofMillis(100))) {
            assertThatThrownBy(() -> gateway.settle(INSTRUCTION))
                    .isInstanceOf(TransientSettlementException.class)
                    .hasMessageContaining("whether it settled is unknown");
            assertThat(interrupted.await(5, TimeUnit.SECONDS)).as("the abandoned call was cancelled").isTrue();
        }
    }

    @Test
    @DisplayName("a rejection keeps its type, because the type is what decides against a retry")
    void failuresKeepTheirType() {
        SettlementRejectedException rejection = new SettlementRejectedException("account closed");
        SettlementGateway rejects = instruction -> {
            throw rejection;
        };

        try (var gateway = new TimeLimitedSettlementGateway(rejects, Duration.ofSeconds(5))) {
            assertThatThrownBy(() -> gateway.settle(INSTRUCTION)).isSameAs(rejection);
        }
    }

    @Test
    @DisplayName("the provider's log lines keep the correlation id of the payout")
    void carriesTheLogContext() {
        AtomicReference<String> seen = new AtomicReference<>();
        SettlementGateway logs = instruction -> seen.set(MDC.get("correlationId"));

        try (var gateway = new TimeLimitedSettlementGateway(logs, Duration.ofSeconds(5));
             var ignored = MDC.putCloseable("correlationId", "corr-abc-123")) {
            gateway.settle(INSTRUCTION);
        }

        assertThat(seen).hasValue("corr-abc-123");
    }
}
