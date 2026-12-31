package io.github.orlandol23.payout.api.payout;

import io.github.orlandol23.payout.api.payout.events.PayoutEventPublisher;
import io.github.orlandol23.payout.contracts.PayoutRequested;
import io.github.orlandol23.payout.outbox.CurrentTrace;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionOperations;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
public class PayoutService {

    private static final Logger log = LoggerFactory.getLogger(PayoutService.class);

    private final PayoutRepository repository;
    private final PayoutEventPublisher eventPublisher;
    private final PayoutLedger ledger;
    private final CurrentTrace currentTrace;
    private final TransactionOperations transactions;
    private final Clock clock;

    /**
     * Constructor injection, so the dependencies are final, the object cannot
     * exist half built, and a unit test can construct it with no Spring context.
     */
    public PayoutService(PayoutRepository repository,
                         PayoutEventPublisher eventPublisher,
                         PayoutLedger ledger,
                         CurrentTrace currentTrace,
                         TransactionOperations transactions,
                         Clock clock) {
        this.repository = repository;
        this.eventPublisher = eventPublisher;
        this.ledger = ledger;
        this.currentTrace = currentTrace;
        this.transactions = transactions;
        this.clock = clock;
    }

    /**
     * Accepts a payout request and stores it as {@code PENDING}.
     *
     * <p><strong>Not annotated {@code @Transactional}, and that is deliberate.</strong>
     * The transaction covers three inserts, the payout, its line in the ledger and
     * the event that announces it, and nothing else. The recovery path below reads the database
     * <em>after</em> catching a constraint violation, and inside the violated
     * transaction that read would fail, because Spring refuses to do further work
     * in one already marked rollback-only. Ending the transaction first is what
     * makes the recovery possible.
     *
     * <p>Note what is <em>not</em> here: a "does this key exist yet" check used to
     * decide whether to insert. Between that check and the insert, a second
     * request can slip in. The lookup below is a fast path that avoids a
     * guaranteed-to-fail insert in the common replay case; correctness comes from
     * {@code ux_payouts_idempotency_key} and the catch block, not from the check.
     *
     * <p>A {@code payout.requested} event is queued only for a payout this call
     * actually created. A replay publishes nothing: the first call already
     * did, and a second event would hand the worker a second unit of work for a
     * payout that has one.
     */
    public PayoutCreation create(CreatePayoutCommand command) {
        if (command.idempotencyKey() != null) {
            Optional<Payout> alreadyCreated = repository.findByIdempotencyKey(command.idempotencyKey());
            if (alreadyCreated.isPresent()) {
                return replay(alreadyCreated.get(), command);
            }
        }

        Instant now = Instant.now(clock);
        Payout payout = Payout.request(
                UUID.randomUUID(),
                command.idempotencyKey(),
                command.amount(),
                command.currency(),
                command.correlationId(),
                now)
                .tracedBy(currentTrace.traceParent());

        try {
            Payout created = transactions.execute(status -> saveAndAnnounce(payout));
            log.info("Created payout {} for {} {}", created.getId(), created.getAmount(), created.getCurrency());
            return PayoutCreation.created(created);
        } catch (DataIntegrityViolationException violation) {
            return recoverFromLostRace(command, violation);
        }
    }

    /**
     * Hands back the payout an idempotency key already created, but only if the
     * request behind the key has not changed.
     *
     * <p>An idempotency key says "this is the same request again". Returning the
     * first payout for a request that is not the same one would answer 200 with
     * a payout for an amount the caller never asked for, and the caller would
     * have no way of noticing. A 422 says the key is spent on something else.
     *
     * <p>A null fingerprint means the row predates V2, so there is nothing to
     * compare against. Unknown is not the same as different: the replay goes
     * through, exactly as it did before the column existed. The alternative
     * would be to fail every replay of every pre-migration payout, which is a
     * migration turning into an outage.
     */
    private PayoutCreation replay(Payout existing, CreatePayoutCommand command) {
        String fingerprint = IdempotencyFingerprint.of(command.amount(), command.currency());
        if (existing.getIdempotencyFingerprint() != null
                && !existing.getIdempotencyFingerprint().equals(fingerprint)) {
            log.warn("Idempotency key {} was already used for payout {} with a different request",
                    command.idempotencyKey(), existing.getId());
            throw new IdempotencyKeyReusedException(command.idempotencyKey(), existing.getId());
        }
        log.info("Replaying payout {} for idempotency key {}", existing.getId(), command.idempotencyKey());
        return PayoutCreation.replayed(existing);
    }

    /**
     * The row, its line in the ledger and its event, in one transaction: all exist
     * or none does.
     *
     * <p>{@code saveAndFlush}, not {@code save}, so the unique index is checked
     * before anything else is written and a lost race costs one statement instead
     * of three.
     */
    private Payout saveAndAnnounce(Payout payout) {
        Payout created = repository.saveAndFlush(payout);
        ledger.accepted(created);
        eventPublisher.publish(new PayoutRequested(
                created.getId(),
                created.getAmount(),
                created.getCurrency(),
                created.getCorrelationId(),
                created.getCreatedAt()));
        return created;
    }

    /**
     * Handles losing the insert race to a concurrent request with the same key.
     *
     * <p>The winner's row is now committed, so re-reading returns it and both
     * callers get the same payout. If the re-read finds nothing, the violation
     * came from some other constraint and hiding it would be a bug, so it is
     * rethrown untouched.
     *
     * <p>The winner goes through the same fingerprint check as any other replay.
     * Two concurrent requests carrying one key and two different bodies are the
     * same mistake as two sequential ones, and the loser of the race must not be
     * the only caller that gets away with it.
     */
    private PayoutCreation recoverFromLostRace(CreatePayoutCommand command,
                                               DataIntegrityViolationException violation) {
        if (command.idempotencyKey() == null) {
            throw violation;
        }
        return repository.findByIdempotencyKey(command.idempotencyKey())
                .map(winner -> {
                    log.info("Lost insert race for idempotency key {}, returning payout {}",
                            command.idempotencyKey(), winner.getId());
                    return replay(winner, command);
                })
                .orElseThrow(() -> violation);
    }

    /**
     * Reads a payout by id.
     *
     * <p>{@code readOnly = true} lets Hibernate skip dirty checking and tells the
     * driver this will not write, which matters once reads are routed to a
     * replica.
     */
    @Transactional(readOnly = true)
    public Payout findById(UUID id) {
        return repository.findById(id).orElseThrow(() -> new PayoutNotFoundException(id));
    }
}
