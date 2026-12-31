// Creates payouts at a constant rate, the way a careful client would: a key per
// request, and the same key again until an answer comes.
//
// Every id the API answered with goes to the console, one per line, so that what the
// client was told can be compared with what the database holds.
import http from 'k6/http';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const API = __ENV.API || 'http://payout-api:8080';
const RUN = __ENV.RUN;
const RATE = Number(__ENV.RATE || 20);
const DURATION = __ENV.DURATION || '60s';
const WITH_FAILURES = __ENV.WITH_FAILURES === 'true';
const GIVE_UP_AFTER = 60;

const firstAnswer = new Trend('first_answer', true);
const accepted = new Counter('accepted');
const abandoned = new Counter('abandoned');
const resent = new Counter('resent');

export const options = {
  scenarios: {
    payouts: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 50,
      maxVUs: 1000,
      gracefulStop: '90s',
    },
  },
  // The API's address changes when its container is restarted.
  dns: { ttl: '0' },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max', 'count'],
};

// What the simulated provider does is decided by the cents. See docs/ARCHITECTURE.md.
function cents() {
  if (WITH_FAILURES) {
    const draw = Math.random();
    if (draw < 0.02) return 13; // unavailable, every time
    if (draw < 0.05) return 66; // rejected
    if (draw < 0.10) return 77; // paid, and the answer is lost
  }
  return Math.floor(Math.random() * 10);
}

export default function () {
  const id = `${RUN}-${__VU}-${__ITER}`;
  const amount = `${1 + Math.floor(Math.random() * 999)}.${String(cents()).padStart(2, '0')}`;
  const body = `{"amount": ${amount}, "currency": "BRL"}`;
  const params = {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': id, 'X-Correlation-Id': id },
    timeout: '5s',
  };

  for (let attempt = 1; attempt <= GIVE_UP_AFTER; attempt++) {
    const response = http.post(`${API}/payouts`, body, params);
    if (attempt === 1) firstAnswer.add(response.timings.duration);
    if (response.status === 201 || response.status === 200) {
      accepted.add(1);
      console.log(response.json('id'));
      return;
    }
    resent.add(1);
    sleep(1);
  }
  abandoned.add(1);
}

export function handleSummary(data) {
  return { [`/results/${RUN}.json`]: JSON.stringify(data.metrics, null, 2) };
}
