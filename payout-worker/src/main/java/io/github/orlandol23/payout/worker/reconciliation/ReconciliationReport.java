package io.github.orlandol23.payout.worker.reconciliation;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * One day, compared.
 *
 * @param day       the day, in UTC
 * @param paid      payments the provider made that day
 * @param confirmed payments the ledger booked that day. Close to {@code paid} and not
 *                  always equal: a payment just before midnight is booked just after
 */
public record ReconciliationReport(LocalDate day, Instant ranAt, int paid, int confirmed, List<Finding> findings) {
}
