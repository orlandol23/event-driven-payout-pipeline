# What happens when it breaks

Every way this pipeline is known to fail, what it does about it, and the test that
proves it. Back to the [README](../README.md).

The promise under test is one sentence: **stop any part at any moment and no payout
is lost, and none is paid twice, provided the provider deduplicates on the payout
id.** Test names are stable, because this page and others link to them.

## A process dies

[`CrashRecoveryIT`](../payout-worker/src/test/java/io/github/orlandol23/payout/worker/recovery/CrashRecoveryIT.java)
kills a worker at each step it takes, against a real PostgreSQL, and lets another
one recover.

| It dies | What the next worker finds | Provider asked | Paid | Test |
| --- | --- | --- | --- | --- |
| after claiming, before asking the provider | a stale lock | once | once | `diesAfterClaimingBeforeAskingTheProvider` |
| after the provider paid, before recording it | a stale lock | twice | once | `diesAfterTheProviderPaidBeforeRecordingIt` |
| while recording a rejection | neither the failure nor its dead letter | twice | never | `diesWhileRecordingAFailure` |
| after recording, before acknowledging the event | a redelivered event and a settled row | once | once | `diesAfterRecordingBeforeAcknowledging` |
| four times in a row on one payout | a stale lock each time | per attempt | once | `survivesOneCrashAfterAnother` |
| on the last attempt, after the provider paid | a payout out of attempts | not again until replayed | once | `aPayoutPaidOnItsLastAttemptIsHealedByAReplay` |

Recovery takes as long as `payout.worker.stale-lock`, five minutes by default. That
is the price of not needing workers to know about each other.

**The last row is the case to understand.** The payout says `FAILED` and the money
moved. Asking the provider once more would settle it, but it would also be an
attempt past the limit, so the pipeline stops there. The nightly
[reconciliation](LEDGER.md#the-reconciliation) finds it, a person replays it, the replay
keeps the payout id, the provider recognises it, and the row learns the truth.

| It dies | What happens | Test |
| --- | --- | --- |
| the API, between the payout and its event | cannot happen: they are one commit | `PayoutApiIT.noPayoutWithoutItsEvent` |
| the relay, after sending and before marking | the record is sent again | `OutboxRelayIT.aCrashBeforeMarkingRepeatsRatherThanLoses` |

## All of it at once

The tests above stop one thing at one step. `scripts/failure-test.sh` runs the real
containers under load and kills workers, broker, API and database, then compares what
the client was told, what the table says and what the provider paid. It runs on every
pull request; [Load and failure](LOAD-AND-FAILURE.md) has the numbers.

## A process is stopped politely

On SIGTERM the worker finishes the payout in its hands and gives back the rest, so
a deploy costs no attempts and leaves no stale locks.

| Source of work | What stops | Test |
| --- | --- | --- |
| Kafka | the poll ends after the current record; the rest are redelivered elsewhere | `PayoutRequestedListenerTest.stopsAfterTheCurrentRecord` |
| the claim scan | the current payout finishes; the others are released, attempt refunded | `PayoutPollerTest.aShutdownReleasesTheRestOfTheBatch`, `PayoutWorkerIT.releasingRefundsTheAttempt` |

It has 30 seconds, and a settlement may take 5. The orchestrator has to allow more
than that before it kills the process: Docker's default is 10, so the compose file
sets `stop_grace_period: 40s`.

## A dependency fails

| What fails | What happens | Test |
| --- | --- | --- |
| Kafka is down, for the API | 201 as usual; the event waits in the outbox | `OutboxRelayIT.aRefusedRecordStaysQueued` |
| Kafka is down, for the worker | the claim scan settles from the table | `PayoutWorkerIT.claimDueFindsRowsNoEventWasPublishedFor` |
| Kafka refuses every record | the relay stops at the first and waits | `OutboxRelayIT.stopsAtTheFirstRefusal` |
| PostgreSQL is down, for the scan | logged; the next scan tries again | `PayoutPollerTest.aFailedScanDoesNotKillTheSchedule` |
| the provider is unavailable | retried on the backoff, then dead lettered `exhausted` | `PayoutProcessorTest.theLastAttemptExhaustsTheBudget` |
| the provider pays and the answer is lost | retried; the provider recognises the payout and pays nothing | `JdbcProviderBooksIT.remembersAcrossARestart` |
| the provider rejects the payout | dead lettered `permanent`, never retried | `PayoutRequestedListenerTest.permanentFailureIsDeadLettered` |
| the provider never answers | cut off after `settlement-timeout`, then as unavailable | `TimeLimitedSettlementGatewayTest.aHangingProviderIsTransient` |
| a record is not JSON | logged and skipped; the next one is consumed | `PayoutRequestedListenerTest.aPoisonRecordDoesNotStopTheContainer` |

## Two of something at once

| What races | Who wins | Test |
| --- | --- | --- |
| two requests with one idempotency key | one insert; the other gets the same payout | `PayoutApiIT.concurrentRequestsWithOneKeyProduceOnePayout` |
| one event delivered twice | the first claim | `PayoutRequestedListenerTest.redeliveryDoesNoWorkTwice` |
| twelve workers on one payout | one claim | `PayoutWorkerIT.exactlyOneClaimWins` |
| a slow worker and the one that replaced it | the holder of the lock token | `PayoutWorkerIT.aSupersededWorkerCannotWrite` |
| two scans at once | they skip each other's rows | `PayoutWorkerIT.claimDueSkipsLockedRows` |
| two relays on one backlog | each record goes to one | `OutboxRelayIT.concurrentRelaysDivideTheWork` |
| ten calls to the provider for one payout | one payment | `JdbcProviderBooksIT.simultaneousCallsPayOnce` |
| two operators replaying one payout | one replay | `PayoutWorkerIT.concurrentReplaysQueueOnce` |

## Somebody configures it wrong

A lock shorter than a slow batch makes workers steal from each other and spend
attempts for nothing. It passes every test and fails on the first slow day, so the
worker refuses to start and names the three values:
`WorkerPropertiesTest.refusesALockShorterThanABatch`.

## Something is wrong and nothing failed

| What is wrong | What notices | Test |
| --- | --- | --- |
| the provider paid and the ledger does not know | the reconciliation | `ReconciliationTest.findsAPaymentNobodyBooked` |
| the ledger says paid and the provider did not | the reconciliation | `ReconciliationTest.findsABookingNobodyPaid` |
| the two have different amounts | the reconciliation | `ReconciliationTest.findsAnotherAmount` |
| a bug books one payment twice | the database refuses it | `LedgerIT.thePaymentIsBookedOnce` |
| somebody edits a movement | the database refuses it | `LedgerIT.theLedgerIsAppendOnly` |

## Tests that moved

These covered a broker failure when the services published to Kafka themselves. The
outbox took that over, and the tests with it:

| Was | Is |
| --- | --- |
| `PayoutServiceTest.aPublishFailureDoesNotFailCreate` | `PayoutApiIT.noPayoutWithoutItsEvent`, `OutboxRelayIT.aRefusedRecordStaysQueued` |
| `PayoutDeadLetterPublisherTest.aBrokerFailureIsLoggedNotThrown` | `PayoutWorkerIT.noFailureWithoutItsDeadLetter`, `OutboxRelayIT.aRefusedRecordStaysQueued` |
| `PayoutEventPublisherTest.doesNotShipTheJavaTypeOnTheWire` | `PayoutApiIT.doesNotShipTheJavaTypeOnTheWire` |

## What it does not survive

- **A provider that does not deduplicate.** Then a crash after the money moved is a
  second payment. No care taken here can change that.
- **Losing PostgreSQL's data.** The table is the source of truth, and Kafka cannot
  rebuild it.
