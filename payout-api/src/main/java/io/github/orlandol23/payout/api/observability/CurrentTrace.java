package io.github.orlandol23.payout.api.observability;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

/**
 * The current trace as a W3C {@code traceparent}, for storing on a row.
 *
 * <p>A header carries a trace across a network hop. It cannot carry one across a
 * database table, and this pipeline's queue is a table: a payout settled by the
 * claim scan never had a Kafka record to read a header from. Persisting the
 * {@code traceparent} with the row is what lets a retry half an hour later still
 * appear in the trace of the request that caused it.
 */
@Component
public class CurrentTrace {

    private final Tracer tracer;

    public CurrentTrace(ObjectProvider<Tracer> tracer) {
        this.tracer = tracer.getIfAvailable(() -> Tracer.NOOP);
    }

    /** Null when there is no trace being recorded, since there is then nothing to join. */
    public String traceParent() {
        Span span = tracer.currentSpan();
        if (span == null || span.isNoop()) {
            return null;
        }
        TraceContext context = span.context();
        return "00-%s-%s-01".formatted(context.traceId(), context.spanId());
    }
}
