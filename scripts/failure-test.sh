#!/usr/bin/env bash
#
# Measures the pipeline under load, then breaks every part of it under load and
# counts what was lost.
#
#   ./scripts/failure-test.sh
#
#   1. steady   20 payouts a second for a minute, nothing broken
#   2. burst    150 a second for 20 seconds, more than the workers can settle
#   3. failure  20 a second while workers, broker, API and database are killed
#
# It runs a stack of its own, named payout-failure-test, and that stack's database
# is thrown away before and after. The ports are the usual ones, so stop the normal
# stack first. Writes report.md to a new directory under build/load. Takes about
# six minutes and needs docker compose and jq. Exits non-zero if a payout was lost,
# was confirmed without being paid, or was paid without the pipeline knowing.
set -euo pipefail
cd "$(dirname "$0")/.."

STEADY_RATE=${STEADY_RATE:-20}
STEADY_SECONDS=${STEADY_SECONDS:-60}
BURST_RATE=${BURST_RATE:-150}
BURST_SECONDS=${BURST_SECONDS:-20}
FAILURE_RATE=${FAILURE_RATE:-20}
FAILURE_SECONDS=${FAILURE_SECONDS:-100}
WORKERS=${WORKERS:-3}
# What the report says was measured. CI checks out a merge commit nobody can look up.
COMMIT=${COMMIT:-}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-240}

LOAD_RESULTS=./build/load/$(date +%Y%m%dT%H%M%S)
export LOAD_RESULTS
export COMPOSE_PROJECT_NAME=payout-failure-test
REPORT=$LOAD_RESULTS/report.md
BLOWS=$LOAD_RESULTS/blows.md

compose() { docker compose -f docker-compose.yml -f docker-compose.load.yml --profile load "$@"; }
fail() { printf '\n  FAILED: %s\n' "$1" >&2; exit 1; }
say() { printf '%s  %s\n' "$(date +%T)" "$1"; }

sql() { compose exec -T postgres psql -v ON_ERROR_STOP=1 -U payout -d payout -qAtF ' | '; }
ask() { sql <<<"$1"; }

# ----------------------------------------------------------------------
# Load
# ----------------------------------------------------------------------

load() { # RUN RATE SECONDS WITH_FAILURES
  compose run --rm --no-deps -T --user "$(id -u)" \
    -e RUN="$1" -e RATE="$2" -e DURATION="$3s" -e WITH_FAILURES="$4" \
    k6 run --quiet --console-output="/results/$1.log" /load/payouts.js
}

accepted_ids() { # RUN: what the client was told
  grep -oE '[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}' "$LOAD_RESULTS/$1.log" | sort -u
}

client() { # RUN METRIC STATISTIC
  jq -r --arg metric "$2" --arg statistic "$3" '.[$metric].values[$statistic] // 0 | round' "$LOAD_RESULTS/$1.json"
}

await_drained() { # RUN
  local open=unknown deadline=$((SECONDS + DRAIN_TIMEOUT))
  while [ $SECONDS -lt $deadline ]; do
    open=$(ask "SELECT count(*) FROM payouts WHERE correlation_id LIKE '$1-%' AND status IN ('PENDING', 'PROCESSING')" 2>/dev/null || echo unknown)
    [ "$open" = 0 ] && return
    sleep 1
  done
  fail "$open payouts of the $1 run are still open after ${DRAIN_TIMEOUT}s"
}

# ----------------------------------------------------------------------
# Damage
# ----------------------------------------------------------------------

STARTED=0
blow() { # DESCRIPTION
  local held
  held=$(ask "SELECT count(*) FROM payouts WHERE status = 'PROCESSING'" 2>/dev/null || echo '?')
  say "$1 ($held payouts in hand)"
  printf '| %ss | %s | %s |\n' "$((SECONDS - STARTED))" "$1" "$held" >>"$BLOWS"
}
at() { while [ $((SECONDS - STARTED)) -lt "$1" ]; do sleep 0.2; done; }
kill9() { docker kill --signal KILL "$@" >/dev/null; }
revive() { docker start "$@" >/dev/null; }

break_everything() {
  local workers api kafka postgres
  mapfile -t workers < <(compose ps -q payout-worker)
  api=$(compose ps -q payout-api)
  kafka=$(compose ps -q kafka)
  postgres=$(compose ps -q postgres)

  at 5
  blow 'SIGKILL one worker, back after 3 seconds'
  kill9 "${workers[0]}"; sleep 3; revive "${workers[0]}"
  at 20
  blow 'SIGKILL every worker, back after 5 seconds'
  kill9 "${workers[@]}"; sleep 5; revive "${workers[@]}"
  at 40
  blow 'SIGKILL the broker, back after 10 seconds'
  kill9 "$kafka"; sleep 10; revive "$kafka"
  at 58
  blow 'SIGTERM one worker, as a deploy does'
  docker stop --timeout 40 "${workers[1]}" >/dev/null; revive "${workers[1]}"
  at 68
  blow 'SIGKILL the API, back after 3 seconds'
  kill9 "$api"; sleep 3; revive "$api"
  at 85
  blow 'SIGKILL PostgreSQL, back after 5 seconds'
  kill9 "$postgres"; sleep 5; revive "$postgres"
}

# ----------------------------------------------------------------------
# Counting
# ----------------------------------------------------------------------

# audit RUN: "what | how many", every line of which has to be zero.
audit() {
  {
    echo 'CREATE TEMP TABLE told (id uuid PRIMARY KEY);'
    echo 'COPY told FROM stdin;'
    accepted_ids "$1"
    echo '\.'
    cat <<SQL
CREATE TEMP TABLE run AS SELECT * FROM payouts WHERE correlation_id LIKE '$1-%';
CREATE TEMP TABLE paid AS SELECT * FROM simulated_provider.calls
  WHERE outcome = 'paid' AND payout_id IN (SELECT id FROM run);
CREATE TEMP TABLE letters AS SELECT record_key::uuid AS payout_id, count(*) AS n FROM outbox
  WHERE topic = 'payout.requested.dlt' AND record_key::uuid IN (SELECT id FROM run) GROUP BY 1;

SELECT 'Accepted by the API and missing from the table', count(*) FROM told WHERE id NOT IN (SELECT id FROM run);
SELECT 'Created twice for one request', count(*) FROM run WHERE id NOT IN (SELECT id FROM told);
SELECT 'Neither confirmed nor failed', count(*) FROM run WHERE status NOT IN ('CONFIRMED', 'FAILED');
SELECT 'Confirmed and never paid', count(*) FROM run
  WHERE status = 'CONFIRMED' AND id NOT IN (SELECT payout_id FROM paid);
SELECT 'Paid and not confirmed', count(*) FROM paid JOIN run ON run.id = payout_id WHERE status <> 'CONFIRMED';
SELECT 'Paid with another amount or currency', count(*) FROM paid JOIN run ON run.id = payout_id
  WHERE (paid.amount, paid.currency) <> (run.amount, run.currency);
SELECT 'Failed without exactly one dead letter', count(*) FROM run LEFT JOIN letters ON run.id = payout_id
  WHERE status = 'FAILED' AND coalesce(n, 0) <> 1;
SELECT 'Dead lettered and not failed', count(*) FROM letters JOIN run ON run.id = payout_id WHERE status <> 'FAILED';
SELECT 'Confirmed without a movement in the ledger, or the other way round', count(*)
  FROM (SELECT id FROM run WHERE status = 'CONFIRMED') c
  FULL JOIN (SELECT payout_id FROM ledger_transfers WHERE kind = 'confirmed' AND payout_id IN (SELECT id FROM run)) l
    ON c.id = l.payout_id WHERE c.id IS NULL OR l.payout_id IS NULL;
SELECT 'Money still in flight with nothing open', coalesce(sum(CASE credit_account WHEN 'payouts:in_flight' THEN amount ELSE -amount END), 0)::float8
  FROM ledger_transfers WHERE payout_id IN (SELECT id FROM run);
SELECT 'Records never published', count(*) FROM outbox
  WHERE published_at IS NULL AND record_key::uuid IN (SELECT id FROM run);
SQL
  } | sql
}

audit_all() {
  local run
  for run in steady burst failure; do audit "$run"; done |
    awk -F ' [|] ' '!($1 in n) { order[++k] = $1 } { n[$1] += $2 }
                    END { for (i = 1; i <= k; i++) print order[i] " | " n[order[i]] }'
}

facts() { # RUN: "what | how many"
  sql <<SQL
CREATE TEMP TABLE run AS SELECT *, mod(trunc(amount * 100), 100) AS cents FROM payouts WHERE correlation_id LIKE '$1-%';
CREATE TEMP TABLE calls AS SELECT c.outcome, run.cents FROM simulated_provider.calls c JOIN run ON run.id = c.payout_id;
SELECT 'Payouts', count(*) FROM run;
SELECT 'Confirmed', count(*) FROM run WHERE status = 'CONFIRMED';
SELECT 'Failed, rejected by the provider on purpose', count(*) FROM run WHERE failure_kind = 'permanent';
SELECT 'Failed, out of attempts', count(*) FROM run WHERE failure_kind = 'exhausted';
SELECT 'Calls to the provider', count(*) FROM calls;
SELECT 'Payments', count(*) FROM calls WHERE outcome = 'paid';
SELECT 'Calls for a payout already paid, whose answer was lost on purpose', count(*) FROM calls
  WHERE outcome = 'repeated' AND cents = 77;
SELECT 'Calls for a payout already paid, because something was killed', count(*) FROM calls
  WHERE outcome = 'repeated' AND cents <> 77;
SQL
}

recovery() { # RUN: how long the tail took, and what it was made of
  ask "SELECT format(E'After the last payout was accepted, the last one to be confirmed took %s seconds and the last one to run out of attempts took %s.\n',
                round(extract(epoch FROM max(updated_at) FILTER (WHERE status = 'CONFIRMED') - max(created_at))),
                coalesce(round(extract(epoch FROM max(updated_at) FILTER (WHERE failure_kind = 'exhausted') - max(created_at))), 0))
         FROM payouts WHERE correlation_id LIKE '$1-%'"
}

timings() { # RUN: "median / p95 / p99 | confirmed a second", from request to confirmation
  ask "SELECT concat_ws(' / ', round(1000 * percentile_cont(0.5) WITHIN GROUP (ORDER BY took)),
                               round(1000 * percentile_cont(0.95) WITHIN GROUP (ORDER BY took)),
                               round(1000 * percentile_cont(0.99) WITHIN GROUP (ORDER BY took))),
              round((count(*) / extract(epoch FROM max(updated_at) - min(created_at)))::numeric, 1)
         FROM (SELECT created_at, updated_at, extract(epoch FROM updated_at - created_at) AS took
                 FROM payouts WHERE correlation_id LIKE '$1-%' AND status = 'CONFIRMED') confirmed"
}

table() { sed 's/.*/| & |/'; }

performance_row() { # RUN LABEL RATE
  printf '| %s | %s | %s | %s / %s / %s | %s |\n' "$2" "$3" "$(client "$1" accepted count)" \
    "$(client "$1" first_answer med)" "$(client "$1" first_answer 'p(95)')" "$(client "$1" first_answer 'p(99)')" \
    "$(timings "$1")"
}

machine() {
  printf 'Commit `%s`, %s, on %s with %s CPUs (%s) and %s of memory. ' \
    "$(cut -c1-7 <<<"${COMMIT:-$(git rev-parse HEAD)}")" "$(date -u +%F)" \
    "$([ -n "${GITHUB_ACTIONS:-}" ] && echo 'a GitHub-hosted runner' || echo 'one machine')" \
    "$(nproc)" "$(sed -n 's/^model name.*: //p' /proc/cpuinfo | head -1)" "$(free -h | awk '/^Mem:/ { print $2 }')"
  printf 'Everything ran on it: k6, the API, %s workers, Kafka, PostgreSQL and Grafana.\n' "$WORKERS"
}

# ----------------------------------------------------------------------

mkdir -p "$LOAD_RESULTS"
trap 'compose down --volumes --remove-orphans >/dev/null 2>&1 || true' EXIT

say "Starting the stack with $WORKERS workers"
compose down --volumes --remove-orphans >/dev/null 2>&1 || true
compose up -d --build --wait --wait-timeout 300 --scale payout-worker="$WORKERS" \
  payout-api payout-worker observability >"$LOAD_RESULTS/up.log" 2>&1 ||
  { cat "$LOAD_RESULTS/up.log"; fail 'the stack did not start'; }

# A cold JVM is not what the steady run is about.
say 'Warming up'
load warmup 20 15 false
await_drained warmup

say "Steady: $STEADY_RATE a second for ${STEADY_SECONDS}s"
load steady "$STEADY_RATE" "$STEADY_SECONDS" false
await_drained steady

say "Burst: $BURST_RATE a second for ${BURST_SECONDS}s"
load burst "$BURST_RATE" "$BURST_SECONDS" false
await_drained burst

say "Failure: $FAILURE_RATE a second for ${FAILURE_SECONDS}s, breaking things"
STARTED=$SECONDS
load failure "$FAILURE_RATE" "$FAILURE_SECONDS" true >"$LOAD_RESULTS/failure-k6.log" 2>&1 &
LOAD=$!
break_everything
wait "$LOAD" || { cat "$LOAD_RESULTS/failure-k6.log"; fail 'the load of the failure run did not finish'; }
await_drained failure
sleep 3 # The last records are published moments after the last payout is settled.

AUDIT=$(audit_all)

{
  machine

  printf '\n### Load\n\n'
  printf '| Run | Requests a second | Accepted | API answer, ms (median / p95 / p99) | Request to confirmed, ms (median / p95 / p99) | Confirmed a second |\n'
  printf '| --- | --- | --- | --- | --- | --- |\n'
  performance_row steady Steady "$STEADY_RATE"
  performance_row burst Burst "$BURST_RATE"

  printf '\n### Failure\n\n'
  printf '| When | What | Payouts in hand |\n| --- | --- | --- |\n'
  cat "$BLOWS"
  printf '\nThe client re-sent %s requests that got no good answer, under the same keys, and gave up on %s. ' \
    "$(client failure resent count)" "$(client failure abandoned count)"
  printf 'It was too busy re-sending to start %s others. ' "$(client failure dropped_iterations count)"
  recovery failure
  printf '| In the failure run | |\n| --- | --- |\n'
  facts failure | table

  printf '\n### What went wrong, in all three runs\n\n| | |\n| --- | --- |\n'
  table <<<"$AUDIT"
} >"$REPORT"

printf '\n'
cat "$REPORT"
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || cat "$REPORT" >>"$GITHUB_STEP_SUMMARY"

[ "$(client failure abandoned count)" = 0 ] ||
  fail 'the client gave up on some requests, so nothing can be said about duplicates'
awk -F ' [|] ' '$2 != 0 { bad = 1 } END { exit bad }' <<<"$AUDIT" ||
  fail 'the last table has something other than zeros in it'
printf '\nNothing was lost. The report is in %s\n' "$REPORT"
