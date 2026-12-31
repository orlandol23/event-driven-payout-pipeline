# The ledger and the reconciliation

Where the money is, and how anybody would notice if that were wrong. Back to the
[README](../README.md).

A payout's status says what the pipeline thinks. It cannot say whether the pipeline is
right. Two things here can: a double-entry ledger, and a daily comparison with the
provider.

## The ledger

Every movement takes from one account and gives to another. There are three accounts
and four movements:

| Movement | When | From (debit) | To (credit) |
| --- | --- | --- | --- |
| `accepted` | the API stores a payout | `client:funds` | `payouts:in_flight` |
| `confirmed` | the provider paid | `payouts:in_flight` | `provider:account` |
| `failed` | the pipeline gives up | `payouts:in_flight` | `client:funds` |
| `replayed` | an operator puts it back | `client:funds` | `payouts:in_flight` |

`payouts:in_flight` is the account to watch. It holds exactly the payouts that are
still open, so when nothing is open it is zero:

```sql
SELECT * FROM ledger_balances;
```

The other two show movement and not wealth, because nothing in this project deposits
money for a client. Amounts are kept per currency and never added across them.

### What the database refuses

These hold whatever the application does, and `LedgerIT` tries to break each one:

- **An unbalanced movement.** One row carries both sides, so half of one cannot be
  written.
- **A movement that is not in the table above,** by a check constraint.
- **A second payment for one payout,** by a unique index.
- **A change to the past.** Updating or deleting a row raises an error. A mistake is
  corrected by another row.

The worker changes the payout and posts the movement in **one SQL statement**, and the
amount comes from the row that statement changed. There is no order in which a crash
leaves one without the other, and no way for a caller to forget. The API posts its
movement in the transaction that creates the payout.

[ADR 2](adr/0002-one-row-per-movement.md) has the shape that was not chosen.

## The reconciliation

At two in the morning UTC each worker compares the day before: every payment the
provider made with every `confirmed` in the ledger. A payment is looked up on the other
side on any day, so one made just before midnight and booked just after is not a
difference.

| Finding | What it means | What to do |
| --- | --- | --- |
| `PAID_NOT_CONFIRMED` | the money left and the pipeline does not know | replay the payout. It keeps its id, so the provider answers without paying again |
| `CONFIRMED_NOT_PAID` | somebody is owed money and was told otherwise | ask the provider first; then a new payout |
| `DIFFERENT_MONEY` | the amounts or currencies differ | a person has to look |

**The first one really happens.** A payout paid on its last attempt, whose answer was
lost, is `FAILED` although the money moved. No status will ever say so. This does, and
the replay fixes it. `./scripts/recovery-drill.sh` goes through exactly that case.

It reads the ledger and the provider and nothing else of the pipeline's state, so a bug
in the pipeline cannot hide itself. Here the provider's side is the table
`simulated_provider.calls`. With a real one it is the statement they send, behind the
same interface, `PaymentRecord`.

```bash
WORKER=http://$(docker compose port payout-worker 8081)

curl -s $WORKER/actuator/reconciliation                              # the last 30 days
curl -s -X POST $WORKER/actuator/reconciliation/$(date -u +%F)       # today so far
```

A finding is logged as an error and counted in `payout.reconciliation.findings`. The
metric has no value until the first run, because "nothing wrong" and "nobody looked"
must not look alike.
