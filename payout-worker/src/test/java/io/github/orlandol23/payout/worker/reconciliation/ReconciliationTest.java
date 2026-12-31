package io.github.orlandol23.payout.worker.reconciliation;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ReconciliationTest {

    private static final LocalDate DAY = LocalDate.parse("2026-07-27");
    private static final Instant NOON = Instant.parse("2026-07-27T12:00:00Z");
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-07-28T02:00:00Z"), ZoneOffset.UTC);

    private final InMemoryRecord ledger = new InMemoryRecord();
    private final InMemoryRecord provider = new InMemoryRecord();
    private final Reconciliation reconciliation = new Reconciliation(ledger, provider, CLOCK);

    @Test
    @DisplayName("the same payments on both sides are no findings, whatever the scale of the amount")
    void agreementIsSilent() {
        UUID payout = UUID.randomUUID();
        ledger.has(payout, "10.5000", NOON);
        provider.has(payout, "10.5", NOON);

        ReconciliationReport report = reconciliation.of(DAY);

        assertThat(report.findings()).isEmpty();
        assertThat(report.paid()).isEqualTo(1);
        assertThat(report.confirmed()).isEqualTo(1);
    }

    @Test
    @DisplayName("a payment the ledger does not have is found")
    void findsAPaymentNobodyBooked() {
        UUID payout = UUID.randomUUID();
        provider.has(payout, "10.00", NOON);

        assertThat(reconciliation.of(DAY).findings()).singleElement().satisfies(finding -> {
            assertThat(finding.payoutId()).isEqualTo(payout);
            assertThat(finding.kind()).isEqualTo(Finding.Kind.PAID_NOT_CONFIRMED);
            assertThat(finding.ours()).isNull();
        });
    }

    @Test
    @DisplayName("a payout booked as paid that the provider never paid is found")
    void findsABookingNobodyPaid() {
        ledger.has(UUID.randomUUID(), "10.00", NOON);

        assertThat(reconciliation.of(DAY).findings())
                .extracting(Finding::kind).containsExactly(Finding.Kind.CONFIRMED_NOT_PAID);
    }

    @Test
    @DisplayName("the same payout for another amount is found")
    void findsAnotherAmount() {
        UUID payout = UUID.randomUUID();
        ledger.has(payout, "10.00", NOON);
        provider.has(payout, "100.00", NOON);

        assertThat(reconciliation.of(DAY).findings())
                .extracting(Finding::kind).containsExactly(Finding.Kind.DIFFERENT_MONEY);
    }

    @Test
    @DisplayName("a payment just before midnight, booked just after, is a match on both days")
    void aDayBoundaryIsNotADifference() {
        UUID payout = UUID.randomUUID();
        provider.has(payout, "10.00", Instant.parse("2026-07-27T23:59:59.900Z"));
        ledger.has(payout, "10.00", Instant.parse("2026-07-28T00:00:00.100Z"));

        assertThat(reconciliation.of(DAY).findings()).isEmpty();
        assertThat(reconciliation.of(DAY.plusDays(1)).findings()).isEmpty();
    }

    private static final class InMemoryRecord implements PaymentRecord {

        private record Payment(Movement movement, Instant at) {
        }

        private final Map<UUID, Payment> payments = new LinkedHashMap<>();

        private void has(UUID payoutId, String amount, Instant at) {
            payments.put(payoutId, new Payment(new Movement(payoutId, new BigDecimal(amount), "BRL"), at));
        }

        @Override
        public List<Movement> between(Instant from, Instant to) {
            return payments.values().stream()
                    .filter(payment -> !payment.at().isBefore(from) && payment.at().isBefore(to))
                    .map(Payment::movement)
                    .toList();
        }

        @Override
        public Optional<Movement> of(UUID payoutId) {
            return Optional.ofNullable(payments.get(payoutId)).map(Payment::movement);
        }
    }
}
