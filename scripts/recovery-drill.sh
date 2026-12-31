#!/usr/bin/env bash
#
# An outage at the provider, from the operator's chair. Two payouts run out of
# attempts. One was never paid. The other was, and the answer got lost: only the
# reconciliation can tell. Both are put back once the provider is up.
#
#   docker compose up -d --build --wait && ./scripts/recovery-drill.sh
#
# The outage is amounts ending in .13 and .77 and a worker allowed one attempt. The
# repair is a worker that no longer fails on .13. Restarts the worker three times,
# and leaves it with its normal settings. Needs curl and docker compose.
set -euo pipefail
cd "$(dirname "$0")/.."

API=${API:-http://localhost:8080}

fail() { printf '\n  FAILED: %s\n' "$1" >&2; exit 1; }
step() { printf '\n%s\n' "$1"; }
ok() { printf '  ok  %s\n' "$1"; }

# field NAME: one scalar out of the flat JSON on stdin.
field() { sed -nE "s/.*\"$1\":\"?([^\",}]*)\"?.*/\1/p"; }

restart_worker() { docker compose up -d --wait --no-deps payout-worker >/dev/null 2>&1; }
restore_worker() { restart_worker || true; }

await() {
  local status
  for _ in $(seq 120); do
    status=$(curl -sS "$API/payouts/$1" | field status)
    [ "$status" = "$2" ] && return
    sleep 0.5
  done
  fail "payout $1 is $status, not $2"
}

create() { # AMOUNT: prints the payout id
  curl -sS -X POST "$API/payouts" -H 'Content-Type: application/json' \
    -d "{\"amount\": $1, \"currency\": \"USD\"}" | field id
}

# replay ID: prints the HTTP status, a space and the body.
replay() {
  curl -sS -X POST "$(management "deadletters/$1")" -H 'Content-Type: application/json' \
    -d '{"requestedBy": "drill", "reason": "provider is back"}' -w '\n%{http_code}' |
    { read -r body; read -r status; echo "$status $body"; }
}

# The worker's port is ephemeral, so that it can be scaled.
management() { echo "http://$(docker compose port payout-worker 8081)/actuator/$1"; }

# Prints today's reconciliation.
reconcile() { curl -sS -X POST "$(management "reconciliation/$(date -u +%F)")"; }

trap restore_worker EXIT

step '1. The provider goes down, and two payouts run out of attempts'
PAYOUT_WORKER_MAX_ATTEMPTS=1 restart_worker
UNPAID=$(create 42.13)
PAID=$(create 42.77)
await "$UNPAID" FAILED
await "$PAID" FAILED
LISTED=$(curl -sS "$(management deadletters)")
[[ $LISTED == *"$UNPAID"* && $LISTED == *"$PAID"* ]] || fail 'the dead letters are not listed'
ok 'both FAILED, and listed at /actuator/deadletters'

step '2. The reconciliation knows which of them was paid'
FOUND=$(reconcile)
[[ $FOUND == *"\"payoutId\":\"$PAID\",\"kind\":\"PAID_NOT_CONFIRMED\""* ]] || fail "it did not find $PAID: $FOUND"
[[ $FOUND != *"$UNPAID"* ]] || fail "it reported $UNPAID, which nobody paid"
ok "$PAID was paid, and the pipeline did not know"

step '3. The provider comes back, and an operator replays both'
PAYOUT_WORKER_SETTLEMENT_TRANSIENT_CENTS=99 restart_worker
for payout in "$UNPAID" "$PAID"; do
  ANSWER=$(replay "$payout")
  [ "${ANSWER%% *}" = 200 ] || fail "the replay answered $ANSWER"
  await "$payout" CONFIRMED
done
ok 'both CONFIRMED, under the ids they always had'
[[ $(reconcile) != *"$PAID"* ]] || fail 'the reconciliation still disagrees'
ok 'and the reconciliation agrees'

step '4. The same replay again changes nothing'
ANSWER=$(replay "$PAID")
[ "${ANSWER%% *}" = 409 ] || fail "the second replay answered $ANSWER"
ok '409, it is no longer failed'

step '5. What was rejected cannot be replayed'
REJECTED=$(create 42.66)
await "$REJECTED" FAILED
ANSWER=$(replay "$REJECTED")
[ "${ANSWER%% *}" = 409 ] || fail "replaying a rejection answered $ANSWER"
ok '409, the provider would say no again'

printf '\nNothing was lost, and nothing was paid twice.\n'
