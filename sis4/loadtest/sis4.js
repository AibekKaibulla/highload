// SIS4 load test, end to end through the ingress -> gateway -> gRPC -> services.
//
//   k6 run -e SCENARIO=step  -e NAME=e4-step  loadtest/sis4.js
//   k6 run -e SCENARIO=constant -e RATE=400 -e DURATION=60s -e NAME=e1-l1 loadtest/sis4.js
//
// Key distribution: Zipf(s) over the 50k seeded polls (Lecture 5: uniform keys hide hot keys and
// stampedes). s = 1.1 -> the top poll gets ~14 % of requests, the top 100 polls ~60 %.
// Mix (MIX env): results 60 / vote 25 / get poll 10 / create 5.
import http from 'k6/http';
import exec from 'k6/execution';
import { SharedArray } from 'k6/data';
import { Counter, Rate, Trend } from 'k6/metrics';

const BASE = __ENV.BASE || 'http://localhost:8080';
const SCENARIO = __ENV.SCENARIO || 'constant';
const RATE = Number(__ENV.RATE || 300);
const DURATION = __ENV.DURATION || '60s';
const NAME = __ENV.NAME || `${SCENARIO}-${RATE}`;
const ZIPF_S = Number(__ENV.ZIPF_S || 1.1);
const HOT_POLL = Number(__ENV.HOT_POLL || 0);       // stampede test: every request on one poll
const USER_MODE = __ENV.USER_MODE || 'random';
// crash tests: "id:optA:optB ..." of fresh polls; votes round-robin over them with UNIQUE users,
// so every accepted vote is a new row and Postgres/Redis totals can be compared exactly.
const TEST_POLLS = (__ENV.TEST_POLLS || '').split(' ').filter((x) => x).map((x) => x.split(':').map(Number));  // random | single (rate-limit test: one abusive user)
const MIX = (__ENV.MIX || 'results=60,vote=25,poll=10,create=5').split(',').map((kv) => {
  const [k, v] = kv.split('=');
  return [k, Number(v)];
});
// step: "rate:duration,..." ramping-arrival-rate targets (each target is reached by a 10 s ramp)
const STEPS = (__ENV.STEPS || '100:60s,200:60s,300:60s,400:60s,500:60s,600:60s,700:60s,800:60s').split(',');

const polls = new SharedArray('polls', () => JSON.parse(open('./data/polls.json')));
const cdf = new SharedArray('zipf', () => {
  const n = 50000;
  const w = new Array(n);
  let sum = 0;
  for (let k = 1; k <= n; k++) { sum += 1 / Math.pow(k, ZIPF_S); w[k - 1] = sum; }
  return w.map((x) => x / sum);
});

function zipfIndex() {
  const u = Math.random();
  let lo = 0;
  let hi = cdf.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (cdf[mid] < u) lo = mid + 1; else hi = mid;
  }
  return lo;
}

function scenarios() {
  if (SCENARIO === 'closed') {
    // closed loop, no think time: measures the maximum throughput X(N) for the USL fit
    return { closed: { executor: 'constant-vus', vus: Number(__ENV.VUS || 120), duration: DURATION } };
  }
  if (SCENARIO === 'step') {
    const stages = [];
    for (const s of STEPS) {
      const [rate, dur] = s.split(':');
      stages.push({ target: Number(rate), duration: '10s' });
      stages.push({ target: Number(rate), duration: dur });
    }
    return {
      step: {
        executor: 'ramping-arrival-rate', startRate: Number(STEPS[0].split(':')[0]), timeUnit: '1s',
        stages, preAllocatedVUs: 100, maxVUs: Number(__ENV.MAX_VUS || 600),
      },
    };
  }
  return {
    constant: {
      executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: Math.min(400, Math.max(50, RATE / 2)), maxVUs: Number(__ENV.MAX_VUS || 600),
    },
  };
}

export const options = {
  scenarios: scenarios(),
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max', 'count'],
  discardResponseBodies: true,
  noConnectionReuse: false,
  tags: { name: NAME },
};

const ops = ['results', 'vote', 'poll', 'create'];
const lat = {};
const okRate = {};
ops.forEach((o) => { lat[o] = new Trend(`lat_${o}`, true); okRate[o] = new Rate(`ok_${o}`); });
const ok = new Rate('ok');
const degraded = new Counter('degraded');       // answered from the gateway's stale copy
const rejected = new Counter('rejected');       // 429 / 503 from limiter, breaker, bulkhead, shedding
const timeouts = new Counter('timeouts');       // 504 deadline exceeded

const totalWeight = MIX.reduce((a, [, w]) => a + w, 0);
function pickOp() {
  let r = Math.random() * totalWeight;
  for (const [k, w] of MIX) { if ((r -= w) < 0) return k; }
  return MIX[0][0];
}

const JSON_H = { 'Content-Type': 'application/json' };
const uuid = () => 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
  const r = (Math.random() * 16) | 0;
  return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
});

export default function () {
  const op = pickOp();
  const it = exec.scenario.iterationInTest;
  let p;
  if (TEST_POLLS.length > 0) p = TEST_POLLS[it % TEST_POLLS.length];
  else p = HOT_POLL > 0 ? polls[HOT_POLL - 1] : polls[zipfIndex()];
  let user = USER_MODE === 'single' ? 42424 : 1 + Math.floor(Math.random() * 100000);
  if (TEST_POLLS.length > 0) user = 1 + (Math.floor(it / TEST_POLLS.length) % 100000);
  let res;
  let good;
  if (op === 'results') {
    res = http.get(`${BASE}/v1/polls/${p[0]}/results`, { tags: { op } });
    good = res.status === 200;
  } else if (op === 'poll') {
    res = http.get(`${BASE}/v1/polls/${p[0]}`, { tags: { op } });
    good = res.status === 200;
  } else if (op === 'vote') {
    const opt = Math.random() < 0.5 ? p[1] : p[2];
    res = http.post(`${BASE}/v1/polls/${p[0]}/votes`, JSON.stringify({ option_id: opt }),
      { headers: { ...JSON_H, 'X-User-Id': String(user) }, tags: { op } });
    // 201 new vote, 200 same vote again, 409 this user already chose the other option: all correct answers
    good = res.status === 201 || res.status === 200 || res.status === 409;
  } else {
    res = http.post(`${BASE}/v1/polls`, JSON.stringify({ question: 'k6 poll?', options: ['yes', 'no'] }),
      { headers: { ...JSON_H, 'X-User-Id': String(user), 'Idempotency-Key': uuid() }, tags: { op } });
    good = res.status === 201;
  }
  lat[op].add(res.timings.duration);
  okRate[op].add(good);
  ok.add(good);
  if (res.headers['X-Degraded']) degraded.add(1);
  if (res.status === 429 || res.status === 503) rejected.add(1, { status: String(res.status) });
  if (res.status === 504) timeouts.add(1);
}

export function handleSummary(data) {
  const m = data.metrics;
  const f = (x) => (x === undefined ? '-' : x.toFixed(1));
  const v = (m.http_req_duration && m.http_req_duration.values) || {};
  const rps = m.http_reqs ? m.http_reqs.values.rate : 0;
  const cnt = (k) => (m[k] ? m[k].values.count : 0);
  const row = `| ${NAME} | ${rps.toFixed(0)} | ${f(v['p(50)'])} | ${f(v['p(95)'])} | ${f(v['p(99)'])} | ${f(v.max)} | `
    + `${((m.ok ? m.ok.values.rate : 0) * 100).toFixed(2)}% | ${cnt('rejected')} | ${cnt('timeouts')} | ${cnt('degraded')} | `
    + `${m.dropped_iterations ? m.dropped_iterations.values.count : 0} |`;
  const perOp = ops.filter((o) => m[`lat_${o}`]).map((o) => {
    const t = m[`lat_${o}`].values;
    return `| ${NAME} | ${o} | ${m[`lat_${o}`].values.count || ''} | ${f(t['p(50)'])} | ${f(t['p(95)'])} | ${f(t['p(99)'])} | `
      + `${((m[`ok_${o}`] ? m[`ok_${o}`].values.rate : 0) * 100).toFixed(2)}% |`;
  }).join('\n');
  return {
    [`results/${NAME}.row`]: row + '\n',
    [`results/${NAME}.ops`]: perOp + '\n',
    [`results/${NAME}.json`]: JSON.stringify(data, null, 1),
    stdout: `${row}\n${perOp}\n`,
  };
}
