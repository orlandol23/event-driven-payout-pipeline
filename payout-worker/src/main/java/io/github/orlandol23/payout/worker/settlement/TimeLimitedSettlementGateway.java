package io.github.orlandol23.payout.worker.settlement;

import io.github.orlandol23.payout.worker.config.WorkerProperties;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Puts a deadline on the provider, whichever provider it is.
 *
 * <p>Without one, a provider that accepts the connection and never answers holds
 * a worker thread for good, and nothing in the retry policy ever runs because
 * nothing ever fails. An HTTP client has timeouts of its own, usually several,
 * and one of them is usually forgotten. This is the single number the lock
 * arithmetic in {@link WorkerProperties} can rely on.
 *
 * <p><strong>A timeout is not a failure to pay, it is not knowing.</strong> The
 * money may have moved. It is reported as transient, so the payout is sent again
 * under the same id, and the provider's own idempotency settles the question.
 */
@Primary
@Component
public class TimeLimitedSettlementGateway implements SettlementGateway, AutoCloseable {

    private final SettlementGateway delegate;
    private final Duration timeout;
    private final ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();

    @Autowired
    public TimeLimitedSettlementGateway(SimulatedSettlementGateway delegate, WorkerProperties properties) {
        this((SettlementGateway) delegate, properties.settlementTimeout());
    }

    TimeLimitedSettlementGateway(SettlementGateway delegate, Duration timeout) {
        this.delegate = delegate;
        this.timeout = timeout;
    }

    @Override
    public void settle(SettlementInstruction instruction) {
        Map<String, String> logContext = MDC.getCopyOfContextMap();
        Future<?> call = calls.submit(() -> {
            if (logContext != null) {
                MDC.setContextMap(logContext);
            }
            delegate.settle(instruction);
        });

        try {
            call.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException noAnswer) {
            call.cancel(true);
            throw new SettlementUnavailableException(
                    "No answer from the provider within %s, so whether it settled is unknown".formatted(timeout));
        } catch (InterruptedException interrupted) {
            call.cancel(true);
            Thread.currentThread().interrupt();
            throw new SettlementUnavailableException("Interrupted while settling");
        } catch (ExecutionException failed) {
            // Rethrown as it was, because its type is the contract: the
            // classifier reads transient or permanent off the exception.
            switch (failed.getCause()) {
                case RuntimeException failure -> throw failure;
                case Error error -> throw error;
                default -> throw new IllegalStateException(failed.getCause());
            }
        }
    }

    @Override
    public void close() {
        calls.shutdownNow();
    }
}
