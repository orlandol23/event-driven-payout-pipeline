package io.github.orlandol23.payout.worker.recovery;

import io.github.orlandol23.payout.outbox.CurrentTrace;
import io.github.orlandol23.payout.outbox.JdbcOutbox;
import io.github.orlandol23.payout.outbox.Outbox;
import io.github.orlandol23.payout.worker.config.WorkerProperties;
import io.github.orlandol23.payout.worker.observability.PayoutMetrics;
import io.github.orlandol23.payout.worker.payout.BackoffSchedule;
import io.github.orlandol23.payout.worker.payout.JdbcPayoutClaimRepository;
import io.github.orlandol23.payout.worker.payout.PayoutClaimRepository;
import io.github.orlandol23.payout.worker.payout.PayoutDeadLetterPublisher;
import io.github.orlandol23.payout.worker.payout.PayoutPoller;
import io.github.orlandol23.payout.worker.payout.PayoutProcessor;
import io.github.orlandol23.payout.worker.settlement.ErrorClassifier;
import io.github.orlandol23.payout.worker.settlement.SettlementGateway;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Tracer;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.function.UnaryOperator;

/**
 * One worker process, built by hand from the production classes.
 *
 * <p>No Spring context, because the subject is what happens when a process dies
 * and another takes over. Making a second one has to be as cheap as calling a
 * constructor, and nothing in memory may survive from the first.
 */
final class WorkerProcess {

    static final int MAX_ATTEMPTS = 5;
    static final Duration STALE_LOCK = Duration.ofMinutes(5);

    private static final WorkerProperties PROPERTIES = new WorkerProperties(
            MAX_ATTEMPTS, STALE_LOCK, Duration.ofSeconds(5), List.of(Duration.ofMinutes(1)),
            Duration.ofSeconds(15), true, 50);

    private final PayoutProcessor processor;
    private final PayoutPoller poller;
    private final DeadLetterReplay replay;
    private final TransactionTemplate transactions;

    /** A healthy worker. */
    WorkerProcess(DataSource dataSource, SettlementGateway provider, Clock clock) {
        this(dataSource, provider, clock, UnaryOperator.identity(), UnaryOperator.identity());
    }

    /** A worker whose table or outbox is wrapped, so it can die at a chosen statement. */
    WorkerProcess(DataSource dataSource,
                  SettlementGateway provider,
                  Clock clock,
                  UnaryOperator<PayoutClaimRepository> aroundTheTable,
                  UnaryOperator<Outbox> aroundTheOutbox) {
        JdbcClient jdbcClient = JdbcClient.create(dataSource);
        JsonMapper jsonMapper = JsonMapper.builder().build();
        PayoutClaimRepository repository =
                aroundTheTable.apply(new JdbcPayoutClaimRepository(jdbcClient, PROPERTIES));
        Outbox outbox = aroundTheOutbox.apply(outbox(jdbcClient, clock));
        PayoutMetrics metrics = new PayoutMetrics(new SimpleMeterRegistry());

        this.transactions = new TransactionTemplate(new JdbcTransactionManager(dataSource));
        this.processor = new PayoutProcessor(
                repository,
                provider,
                new ErrorClassifier(),
                new BackoffSchedule(PROPERTIES),
                new PayoutDeadLetterPublisher(outbox, jsonMapper),
                PROPERTIES,
                metrics,
                ObservationRegistry.NOOP,
                transactions,
                clock);
        this.poller = new PayoutPoller(repository, processor, PROPERTIES, metrics, ObservationRegistry.NOOP, clock);
        this.replay = new DeadLetterReplay(jdbcClient, outbox, jsonMapper, clock);
    }

    private static Outbox outbox(JdbcClient jdbcClient, Clock clock) {
        return new JdbcOutbox(jdbcClient, JsonMapper.builder().build(),
                new CurrentTrace(new StaticListableBeanFactory().getBeanProvider(Tracer.class)), clock, () -> { });
    }

    /** What the Kafka listener does with a record. */
    boolean receives(UUID payoutId) {
        return processor.claimAndProcess(payoutId);
    }

    /** What an operator does. The transaction is the one {@code @Transactional} would open. */
    DeadLetterReplay.Result replays(UUID payoutId) {
        return transactions.execute(status -> replay.replay(payoutId, "ana", "provider is back"));
    }

    /** What the scheduler does every poll interval. */
    void scans() {
        poller.claimDuePayouts();
    }
}
