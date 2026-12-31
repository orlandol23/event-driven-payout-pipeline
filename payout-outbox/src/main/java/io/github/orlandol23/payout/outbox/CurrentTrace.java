package io.github.orlandol23.payout.outbox;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import org.springframework.beans.factory.ObjectProvider;

/**
 * The current trace as a W3C {@code traceparent}, for storing in a table.
 *
 * <p>A header carries a trace across a network hop. It cannot carry one across a
 * database, and this pipeline crosses two tables: a record waits in the outbox,
 * and a payout found by the claim scan never had a Kafka record at all. Storing
 * the {@code traceparent} with the row is what lets a retry half an hour later
 * still appear in the trace of the request that caused it.
 */
public class CurrentTrace {

    /** Header name defined by W3C Trace Context, and the one every tracer reads. */
    public static final String TRACE_PARENT = "traceparent";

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
