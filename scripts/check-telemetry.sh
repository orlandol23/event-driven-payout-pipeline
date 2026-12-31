#!/usr/bin/env bash
#
# Proves that the telemetry shows what the documentation says it shows:
#
#   1. one payout is one trace, from the HTTP request to the settlement
#   2. that still holds when Kafka is down and the claim scan does the work
#   3. every panel on the dashboard has data behind it
#
# Runs against the compose stack and talks only to the API and to Grafana. Stops
# and restarts the broker, so point it at a stack nobody else is using. Needs jq.
set -euo pipefail

cd "$(dirname "$0")/.."

API=${API:-http://localhost:8080}
GRAFANA=${GRAFANA:-http://localhost:3000}
DASHBOARD=observability/dashboards/payout-pipeline.json
TIMEOUT=${TIMEOUT:-90}

fail() { printf '\n  FAILED: %s\n' "$1" >&2; exit 1; }
ok() { printf '  ok  %s\n' "$1"; }
hex() { od -An -N"$1" -tx1 /dev/urandom | tr -d ' \n'; }

# eventually DESCRIPTION COMMAND...: retries until COMMAND succeeds.
eventually() {
  local what=$1 deadline=$((SECONDS + TIMEOUT))
  shift
  until "$@"; do
    [ $SECONDS -lt $deadline ] || fail "$what within ${TIMEOUT}s"
    sleep 1
  done
}

create_traced() { # TRACE_ID: prints the payout id
  curl -sSf -X POST "$API/payouts" -H 'Content-Type: application/json' \
    -H "traceparent: 00-$1-$(hex 8)-01" -d '{"amount": 10.00, "currency": "BRL"}' | jq -r .id
}
confirmed() { [ "$(curl -sSf "$API/payouts/$1" | jq -r .status)" = CONFIRMED ]; }

services_in() { # TRACE_ID: the services with a span in the trace
  curl -s "$GRAFANA/api/datasources/proxy/uid/tempo/api/traces/$1" -H 'Accept: application/json' \
    | jq -r '[.. | objects | select(.key? == "service.name") | .value.stringValue] | unique | join(",")' 2>/dev/null
}
one_trace() { [ "$(services_in "$1")" = payout-api,payout-worker ]; }

query() { curl -sG "$GRAFANA/api/datasources/proxy/uid/prometheus/api/v1/query" --data-urlencode "query=$1"; }
has_data() { [ "$(query "$1" | jq '.data.result | length' 2>/dev/null || echo 0)" -gt 0 ]; }

printf '1. A payout delivered by Kafka\n'
TRACE=$(hex 16)
PAYOUT=$(create_traced "$TRACE")
eventually "payout $PAYOUT was not confirmed" confirmed "$PAYOUT"
eventually "trace $TRACE does not hold both services" one_trace "$TRACE"
ok "one trace, both services: $TRACE"

printf '2. A payout whose event cannot be published\n'
docker compose stop kafka >/dev/null 2>&1
TRACE=$(hex 16)
PAYOUT=$(create_traced "$TRACE")
eventually "payout $PAYOUT was not confirmed by the scan" confirmed "$PAYOUT"
eventually "trace $TRACE does not hold both services" one_trace "$TRACE"
ok "settled by the scan, still one trace: $TRACE"
docker compose up -d --wait kafka >/dev/null 2>&1

printf '3. The dashboard\n'
while IFS=$'\t' read -r title expr; do
  eventually "no data behind '$title': $expr" has_data "$expr"
  ok "$title"
done < <(jq -r '.panels[] | .title as $t | .targets[] | [$t, .expr] | @tsv' "$DASHBOARD")

printf '\nEvery panel has data and every payout has one trace.\n'
