// SIS #3 database benchmark. Calls poll-service / vote-service REST directly (no gateway),
// with X-Bypass-Cache on reads so every request reaches PostgreSQL.
//   OP=vote | results_miss | list | list_creator | mixed (30% vote, 40% results, 20% creator, 10% list)
//   k6 run -e OP=results_miss -e RATE=500 -e NAME=s0-results loadtest/bench-db.js
import http from 'k6/http';
import exec from 'k6/execution';
import { Rate } from 'k6/metrics';

const OP = __ENV.OP || 'mixed';
const RATE = Number(__ENV.RATE || 500);
const DURATION = __ENV.DURATION || '20s';
const NAME = __ENV.NAME || `${OP}-${RATE}`;
const POLL = __ENV.POLL_URL || 'http://localhost:8091'; // in Docker: http://poll-service:8081
const VOTE = __ENV.VOTE_URL || 'http://localhost:8092'; // in Docker: http://vote-service:8081
const HOT = 50; // seed polls 1..50 have 4,000 votes each

const ok = new Rate('ok');

export const options = {
  scenarios: {
    load: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Number(__ENV.VUS || 60),
      maxVUs: Number(__ENV.MAX_VUS || 300),
    },
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  discardResponseBodies: true,
};

export function setup() {
  const polls = [];
  let after = 0;
  for (let page = 0; page < 2; page++) {
    const res = http.get(`${POLL}/internal/polls?after_id=${after}&limit=1000`, {
      responseType: 'text',
      headers: { 'X-Deadline-Ms': '5000', 'X-Bypass-Cache': 'true' },
    });
    const batch = JSON.parse(res.body).polls;
    batch.forEach((p) => polls.push({ id: p.poll_id, opts: p.options.map((o) => o.option_id) }));
    if (batch.length === 0) break;
    after = batch[batch.length - 1].poll_id;
  }
  if (polls.length <= HOT) throw new Error('Not enough polls; run loadtest/seed.sql first');
  return { polls };
}

const READ = { 'X-Deadline-Ms': '2000', 'X-Bypass-Cache': 'true' };
const rnd = (n) => Math.floor(Math.random() * n);

export default function (data) {
  const i = exec.scenario.iterationInTest;
  let op = OP;
  if (OP === 'mixed') {
    const b = i % 10;
    op = b < 3 ? 'vote' : b < 7 ? 'results_miss' : b < 9 ? 'list_creator' : 'list';
  }

  let res;
  let good = [200];
  if (op === 'vote') {
    // Random (poll, user) pair outside the hot polls: practically always a NEW row,
    // so every stage measures the same work (insert + index maintenance), not duplicates.
    const poll = data.polls[HOT + rnd(data.polls.length - HOT)];
    const user = 1 + rnd(100000);
    good = [200, 201];
    res = http.post(
      `${VOTE}/internal/polls/${poll.id}/votes`,
      JSON.stringify({ option_id: poll.opts[rnd(poll.opts.length)] }),
      { headers: { 'Content-Type': 'application/json', 'X-Deadline-Ms': '2000', 'X-User-Id': String(user) }, timeout: '2s' },
    );
  } else if (op === 'results_miss') {
    res = http.get(`${VOTE}/internal/polls/${data.polls[i % HOT].id}/results`, { headers: READ, timeout: '2s' });
  } else if (op === 'list_creator') {
    res = http.get(`${POLL}/internal/polls?creator_id=${1 + rnd(10000)}&limit=50`, { headers: READ, timeout: '2s' });
  } else {
    res = http.get(`${POLL}/internal/polls?after_id=${rnd(49900)}&limit=100`, { headers: READ, timeout: '2s' });
  }
  ok.add(good.includes(res.status));
}

export function handleSummary(data) {
  const m = data.metrics;
  const v = (m.http_req_duration && m.http_req_duration.values) || {};
  const rps = m.iterations ? m.iterations.values.rate : 0;
  const f = (x) => (x === undefined ? '-' : x.toFixed(1));
  const row = `| ${NAME} | ${rps.toFixed(0)} | ${f(v['p(50)'])} | ${f(v['p(95)'])} | ${f(v['p(99)'])} | ${f(v.max)} | `
    + `${((m.ok ? m.ok.values.rate : 0) * 100).toFixed(2)}% | ${m.dropped_iterations ? m.dropped_iterations.values.count : 0} |`;
  return { [`results/${NAME}.row`]: row + '\n', stdout: row + '\n' };
}
