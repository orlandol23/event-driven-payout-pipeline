package io.github.orlandol23.payout.worker.reconciliation;

import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

/** Reads the recent reconciliations and runs one for a given day, on the management port. */
@Component
@Endpoint(id = "reconciliation")
public class ReconciliationEndpoint {

    private final ReconciliationJob job;

    public ReconciliationEndpoint(ReconciliationJob job) {
        this.job = job;
    }

    @ReadOperation
    public Map<String, List<ReconciliationReport>> recent() {
        return Map.of("reconciliations", job.recent());
    }

    /** @param day {@code 2026-12-31}, in UTC. Today is allowed, and says how the day is going */
    @WriteOperation
    public ReconciliationReport reconcile(@Selector LocalDate day) {
        return job.reconcile(day);
    }
}
