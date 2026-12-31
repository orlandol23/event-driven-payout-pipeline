# 2. One ledger row per movement

Accepted, December 2026.

## Context

The usual double-entry schema has a transfer and two or more entries below it, and a
rule that the entries add up to zero. PostgreSQL cannot say "these rows add up to zero"
in a check constraint. It takes a deferred trigger, and that trigger is then the only
thing between the ledger and a movement that creates money.

## Decision

Put both sides on one row: a debit account, a credit account, one amount. A movement
that does not balance has no way of being written, so there is no rule to enforce.
[TigerBeetle](https://docs.tigerbeetle.com/concepts/debit-credit/), a database built for
ledgers, models a transfer the same way.

A view turns the rows into balances. The allowed movements are a check constraint,
because there are four and a new one deserves a migration somebody reviews.

## What it costs

- **A movement with three sides takes two rows.** A fee kept by the provider would be
  the payment and then the fee, linked by the payout id. Nothing here has one.
- **Balances are computed, not stored.** The view reads the whole table. Asking for
  balances often, over years of payouts, would need a running total per day.
- **No accounts per client,** because this project has no clients to tell apart. That
  is one more column when it does.

## Rejected

| Option | Why not |
| --- | --- |
| Transfers with entries and a deferred trigger | More general than four two-sided movements need, and it moves the guarantee from the shape of the table to a trigger |
| A trigger on `payouts` that posts by itself | It could not be forgotten, and nobody reading the worker would know that it posts. One statement that does both is as safe and is visible |
| A separate ledger database | Two commits again, which is the problem [ADR 1](0001-transactional-outbox.md) exists to avoid |
