#!/usr/bin/env bash
#
# The README walk-through, as assertions. Every payout below goes through the
# running stack: HTTP, PostgreSQL, Kafka, the worker and the simulated provider.
#
#   docker compose up -d --build --wait && ./scripts/demo.sh
#
# Needs curl and nothing else. Exits non-zero on the first broken promise, which
# is what lets CI run the same script a reader does.
set -euo pipefail

API=${API:-http://localhost:8080}
SETTLE_TIMEOUT=${SETTLE_TIMEOUT:-60}
RUN=$(date +%s)-$$

BODY=
STATUS=

fail() {
  printf '\n  FAILED: %s\n  last response: %s %s\n' "$1" "$STATUS" "$BODY" >&2
  exit 1
}

step() { printf '\n%s\n' "$1"; }
ok() { printf '  ok  %s\n' "$1"; }

# request METHOD PATH [curl args...]: sets STATUS and BODY.
request() {
  local method=$1 path=$2 response
  shift 2
  response=$(curl -sS -X "$method" "$API$path" -w '\n%{http_code}' "$@") || fail "cannot reach $API"
  STATUS=${response##*$'\n'}
  BODY=${response%$'\n'*}
}

create() {
  local amount=$1 currency=$2
  shift 2
  request POST /payouts -H 'Content-Type: application/json' \
    -d "{\"amount\": $amount, \"currency\": \"$currency\"}" "$@"
}

# field NAME: one scalar out of the flat JSON body.
field() { sed -nE "s/.*\"$1\":\"?([^\",}]*)\"?.*/\1/p" <<<"$BODY"; }

expect_status() { [ "$STATUS" = "$1" ] || fail "expected HTTP $1"; }

# await ID STATUS: polls until the payout reaches STATUS.
await() {
  local deadline=$((SECONDS + SETTLE_TIMEOUT))
  while [ $SECONDS -lt $deadline ]; do
    request GET "/payouts/$1"
    expect_status 200
    [ "$(field status)" = "$2" ] && return
    sleep 0.5
  done
  fail "payout $1 did not reach $2 within ${SETTLE_TIMEOUT}s"
}

step '1. A payout is accepted, then settled'
KEY="demo-$RUN"
create 125.50 BRL -H "Idempotency-Key: $KEY" -H "X-Correlation-Id: demo-$RUN"
expect_status 201
PAYOUT=$(field id)
ok "201 Created, $PAYOUT is $(field status)"
await "$PAYOUT" CONFIRMED
ok "CONFIRMED on attempt $(field attempts)"

step '2. The same request again creates nothing'
create 125.50 BRL -H "Idempotency-Key: $KEY"
expect_status 200
[ "$(field id)" = "$PAYOUT" ] || fail 'a replay returned a different payout'
ok '200 OK with the same payout'

step '3. The same key with a different body is refused'
create 999.99 BRL -H "Idempotency-Key: $KEY"
expect_status 422
ok '422, the key is already spent on another request'

step '4. An amount ending in .66 is rejected by the provider, once'
create 42.66 USD
expect_status 201
REJECTED=$(field id)
await "$REJECTED" FAILED
[ "$(field attempts)" = 1 ] || fail 'a permanent failure was retried'
ok 'FAILED after 1 attempt, dead lettered to payout.requested.dlt'

step '5. An amount ending in .13 is a transient failure, scheduled to retry'
create 42.13 USD
expect_status 201
RETRIED=$(field id)
deadline=$((SECONDS + SETTLE_TIMEOUT))
until [ "$(field attempts)" != 0 ] && [ "$(field status)" = PENDING ]; do
  [ $SECONDS -lt $deadline ] || fail 'the transient failure was never recorded'
  sleep 0.5
  request GET "/payouts/$RETRIED"
done
ok "PENDING again after attempt $(field attempts), next one at $(field nextAttemptAt)"

printf '\nEvery promise held.\n'
