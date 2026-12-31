package io.github.orlandol23.payout.worker.payout;

import io.github.orlandol23.payout.contracts.PayoutRequested;
import io.github.orlandol23.payout.contracts.PayoutTopics;
import io.github.orlandol23.payout.outbox.Outbox;
import io.github.orlandol23.payout.outbox.OutboxRecord;
import io.github.orlandol23.payout.worker.correlation.CorrelationId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.HashMap;
import java.util.Map;

/**
 * Queues payouts that will never settle for {@code payout.requested.dlt}.
 *
 * <p>The record body is the original {@code payout.requested} event, unchanged.
 * The diagnosis goes in headers instead, where a consumer can filter on it
 * without deserialising a body it may not understand.
 *
 * <p>Four headers, each answering a question whoever drains this topic will
 * otherwise ask: which request was this ({@code X-Correlation-Id}), was it
 * rejected or did it run out of attempts ({@code X-Failure-Kind}), what did the
 * provider say ({@code X-Failure-Reason}), and how many times did we try
 * ({@code X-Attempts}).
 *
 * <p>Written to the {@link Outbox}, in the transaction that marks the row
 * {@code FAILED}. This is where the outbox matters most: a lost
 * {@code payout.requested} is found by the claim scan, but nothing ever looks at
 * a {@code FAILED} row again, so a dead letter lost here was an alert nobody
 * would have known to miss.
 */
@Component
public class PayoutDeadLetterPublisher {

    private static final Logger log = LoggerFactory.getLogger(PayoutDeadLetterPublisher.class);

    /** {@code permanent} or {@code exhausted}. See {@link DeadLetterReason}. */
    public static final String FAILURE_KIND_HEADER = "X-Failure-Kind";

    /** The last error, as recorded on the row. Already truncated. */
    public static final String FAILURE_REASON_HEADER = "X-Failure-Reason";

    /** How many attempts the payout consumed before it was given up on. */
    public static final String ATTEMPTS_HEADER = "X-Attempts";

    private final Outbox outbox;
    private final JsonMapper jsonMapper;

    public PayoutDeadLetterPublisher(Outbox outbox, JsonMapper jsonMapper) {
        this.outbox = outbox;
        this.jsonMapper = jsonMapper;
    }

    /**
     * Queues one dead letter in the current transaction, keyed by payout id like
     * the original event, so a payout's history stays on one partition.
     */
    public void publish(PayoutRequested event, DeadLetterReason reason, String failureReason, int attempts) {
        Map<String, String> headers = new HashMap<>();
        headers.put(CorrelationId.HEADER, event.correlationId());
        headers.put(FAILURE_KIND_HEADER, reason.wireValue());
        headers.put(ATTEMPTS_HEADER, String.valueOf(attempts));
        if (failureReason != null) {
            headers.put(FAILURE_REASON_HEADER, failureReason);
        }

        outbox.append(new OutboxRecord(
                PayoutTopics.PAYOUT_REQUESTED_DLT,
                event.payoutId().toString(),
                jsonMapper.writeValueAsString(event),
                headers));
        log.warn("Dead lettering payout {} to {} after {} attempt(s): {}",
                event.payoutId(), PayoutTopics.PAYOUT_REQUESTED_DLT, attempts, failureReason);
    }
}
