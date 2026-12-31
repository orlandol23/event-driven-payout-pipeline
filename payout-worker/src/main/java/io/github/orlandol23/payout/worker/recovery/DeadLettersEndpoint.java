package io.github.orlandol23.payout.worker.recovery;

import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.boot.actuate.endpoint.web.WebEndpointResponse;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * {@code /actuator/deadletters}: the operator's way in.
 *
 * <p>A management endpoint and not a route on the public API, because this is not
 * something a caller of the API should ever be able to do. The worker serves no
 * business traffic, so its port can be closed to everything but operators.
 *
 * <p>It has no authentication of its own, like the rest of this repository, and
 * says so in {@code docs/LIMITATIONS.md}. {@code requestedBy} is therefore a
 * statement and not a proof: it records who said they did it.
 */
@Component
@Endpoint(id = "deadletters")
public class DeadLettersEndpoint {

    private static final int REQUESTED_BY_MAX = 128;
    private static final int REASON_MAX = 1024;

    private final DeadLetterReplay replay;

    public DeadLettersEndpoint(DeadLetterReplay replay) {
        this.replay = replay;
    }

    @ReadOperation
    public Map<String, List<DeadLetter>> list() {
        return Map.of("deadLetters", replay.list());
    }

    @WriteOperation
    public WebEndpointResponse<Map<String, String>> replay(@Selector UUID payoutId, String requestedBy, String reason) {
        if (isBlankOrLongerThan(REQUESTED_BY_MAX, requestedBy) || isBlankOrLongerThan(REASON_MAX, reason)) {
            return answer(WebEndpointResponse.STATUS_BAD_REQUEST, "invalid",
                    "requestedBy (up to %d characters) and reason (up to %d) are both required"
                            .formatted(REQUESTED_BY_MAX, REASON_MAX));
        }
        return switch (replay.replay(payoutId, requestedBy, reason)) {
            case QUEUED -> answer(WebEndpointResponse.STATUS_OK, "queued",
                    "The payout is PENDING again, under the same id");
            case NOT_FOUND -> answer(WebEndpointResponse.STATUS_NOT_FOUND, "not_found",
                    "No payout has this id");
            case NOT_FAILED -> answer(409, "not_failed",
                    "Only a FAILED payout can be replayed, and this one is not");
            case NOT_RETRYABLE -> answer(409, "not_retryable",
                    "The provider rejected this payout, so the same request gets the same answer. "
                            + "Correct it and create a new payout instead");
        };
    }

    private static boolean isBlankOrLongerThan(int max, String value) {
        return value.isBlank() || value.length() > max;
    }

    private static WebEndpointResponse<Map<String, String>> answer(int status, String result, String detail) {
        return new WebEndpointResponse<>(Map.of("result", result, "detail", detail), status);
    }
}
