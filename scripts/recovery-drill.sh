#!/usr/bin/env bash
#
# An outage at the provider, from the operator's chair: a payout runs out of
# attempts, shows up as a dead letter, and is put back once the provider is up.
#
#   docker compose up -d --build --wait && ./scripts/recovery-drill.sh
#
# The outage is an amount ending in .13 and a worker allowed one attempt. The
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

# replay ID: prints the HTTP status, a space and the body.
replay() {
  curl -sS -X POST "$(dead_letters)/$1" -H 'Content-Type: application/json' \
    -d '{"requestedBy": "drill", "reason": "provider is back"}' -w '\n%{http_code}' |
    { read -r body; read -r status; echo "$status $body"; }
}

# The worker's port is ephemeral, so that it can be scaled.
dead_letters() { echo "http://$(docker compose port payout-worker 8081)/actuator/deadletters"; }

trap restore_worker EXIT

step '1. The provider goes down, and a payout runs out of attempts'
PAYOUT_WORKER_MAX_ATTEMPTS=1 restart_worker
PAYOUT=$(curl -sS -X POST "$API/payouts" -H 'Content-Type: application/json' \
  -d '{"amount": 42.13, "currency": "USD"}' | field id)
await "$PAYOUT" FAILED
ok "$PAYOUT is FAILED"
curl -sS "$(dead_letters)" | grep -q "$PAYOUT" || fail 'the dead letter is not listed'
ok 'and listed at /actuator/deadletters'

step '2. The provider comes back, and an operator replays the payout'
PAYOUT_WORKER_SETTLEMENT_TRANSIENT_CENTS=99 restart_worker
ANSWER=$(replay "$PAYOUT")
[ "${ANSWER%% *}" = 200 ] || fail "the replay answered $ANSWER"
ok '200, queued under the same id'
await "$PAYOUT" CONFIRMED
ok 'CONFIRMED'

step '3. The same replay again changes nothing'
ANSWER=$(replay "$PAYOUT")
[ "${ANSWER%% *}" = 409 ] || fail "the second replay answered $ANSWER"
ok '409, it is no longer failed'

step '4. What was rejected cannot be replayed'
REJECTED=$(curl -sS -X POST "$API/payouts" -H 'Content-Type: application/json' \
  -d '{"amount": 42.66, "currency": "USD"}' | field id)
await "$REJECTED" FAILED
ANSWER=$(replay "$REJECTED")
[ "${ANSWER%% *}" = 409 ] || fail "replaying a rejection answered $ANSWER"
ok '409, the provider would say no again'

printf '\nNothing was lost, and one payout was paid once.\n'
