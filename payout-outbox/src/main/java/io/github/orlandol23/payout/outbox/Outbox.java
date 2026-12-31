package io.github.orlandol23.payout.outbox;

/**
 * Where a record goes when it must be published if, and only if, the current
 * transaction commits.
 *
 * <p>The database and the broker cannot commit together. Writing the record next
 * to the state change turns two commits into one, and leaves the publishing to a
 * relay that can retry for as long as it takes. See
 * {@code docs/adr/0001-transactional-outbox.md}.
 */
public interface Outbox {

    /**
     * Adds a record to the current transaction.
     *
     * @throws org.springframework.transaction.IllegalTransactionStateException
     *         when there is no transaction to join, because a record written on
     *         its own is the bug this interface exists to remove
     */
    void append(OutboxRecord record);
}
