package io.github.orlandol23.payout.worker.reconciliation;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Compares what we booked with what the provider paid.
 *
 * <p>Everything else in this pipeline prevents a disagreement. This looks for one,
 * and does not assume the rest works. It reads the two sides and none of the
 * pipeline's own state, so a bug in the pipeline cannot hide itself here.
 */
class Reconciliation {

    private final PaymentRecord ledger;
    private final PaymentRecord provider;
    private final Clock clock;

    Reconciliation(PaymentRecord ledger, PaymentRecord provider, Clock clock) {
        this.ledger = ledger;
        this.provider = provider;
        this.clock = clock;
    }

    /**
     * Takes the payments either side has for the day and looks each one up on the
     * other side, on any day. A payment at 23:59:59 booked at 00:00:01 is therefore
     * a match, and not two findings on two days.
     */
    ReconciliationReport of(LocalDate day) {
        Instant from = day.atStartOfDay(ZoneOffset.UTC).toInstant();
        Instant to = day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant();
        Map<UUID, Movement> booked = byPayout(ledger.between(from, to));
        Map<UUID, Movement> paid = byPayout(provider.between(from, to));

        List<Finding> findings = new ArrayList<>();
        paid.forEach((payoutId, theirs) ->
                compare(payoutId, find(payoutId, booked, ledger), theirs).ifPresent(findings::add));
        booked.forEach((payoutId, ours) -> {
            if (!paid.containsKey(payoutId)) {
                compare(payoutId, ours, provider.of(payoutId).orElse(null)).ifPresent(findings::add);
            }
        });
        return new ReconciliationReport(day, Instant.now(clock), paid.size(), booked.size(), findings);
    }

    private static Movement find(UUID payoutId, Map<UUID, Movement> sameDay, PaymentRecord anyDay) {
        Movement found = sameDay.get(payoutId);
        return found != null ? found : anyDay.of(payoutId).orElse(null);
    }

    private static Optional<Finding> compare(UUID payoutId, Movement ours, Movement theirs) {
        return ours != null && theirs != null && ours.isSameMoneyAs(theirs)
                ? Optional.empty()
                : Optional.of(Finding.between(payoutId, ours, theirs));
    }

    private static Map<UUID, Movement> byPayout(List<Movement> movements) {
        return movements.stream().collect(Collectors.toMap(Movement::payoutId, Function.identity()));
    }
}
