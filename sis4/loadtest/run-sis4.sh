#!/usr/bin/env bash
# SIS4 experiments on the kind cluster (k8s/up.sh first). Run from sis4/:
#   bash loadtest/run-sis4.sh e1        caching: none / redis / l1+redis, stampede, Redis outage
#   bash loadtest/run-sis4.sh e2        Kafka: write bill, crash tests, broker loss, poison -> DLT
#   bash loadtest/run-sis4.sh e3        resilience: breaker, bulkhead, retry budget, rate limit
#   bash loadtest/run-sis4.sh e4        HPA step test, maxConnectionAge, rolling update, CPU limit
#   bash loadtest/run-sis4.sh e5        bottleneck: profile at the knee, USL fit
#   bash loadtest/run-sis4.sh all
# One variable at a time: every experiment starts from defaults() and changes one switch.
# Results: results/<experiment>-*.{row,ops,json,csv.gz,png} and results/summary-<exp>.md
set -uo pipefail
cd "$(dirname "$0")/.."
. loadtest/k8s-lib.sh
mkdir -p results
REPS=${REPS:-3}
log() { echo "[$(date +%T)] $*"; }
ROW_HEADER='| run | RPS | p50 ms | p95 ms | p99 ms | max ms | ok | rejected | timeouts | degraded | dropped |
|---|---|---|---|---|---|---|---|---|---|---|'
OPS_HEADER='| run | op | requests | p50 ms | p95 ms | p99 ms | ok |
|---|---|---|---|---|---|---|'

# k6 <name> <seconds-for-collector|0> [-e K=V ...]
k6run() {
  local name=$1 collect=$2; shift 2
  local cpid=""
  if [ "$collect" -gt 0 ]; then
    INTERVAL=5 bash loadtest/collect.sh "results/$name" "$collect" & cpid=$!
  fi
  local out=()
  [ "${TIMELINE:-0}" = 1 ] && out=(--out "csv=results/$name.csv.gz")
  k6 run --quiet "${out[@]}" -e NAME="$name" "$@" loadtest/sis4.js > "results/$name.log" 2>&1
  [ -n "$cpid" ] && { kill "$cpid" 2>/dev/null; wait "$cpid" 2>/dev/null; }
  cat "results/$name.row" 2>/dev/null
}

warmup() { log "warm-up"; k6 run --quiet -e SCENARIO=constant -e RATE=150 -e DURATION=30s -e NAME=warmup loadtest/sis4.js >/dev/null 2>&1; }

# Counter of a metric summed over all pods, from Prometheus (for before/after deltas)
psum() { prom_q "sum($1)"; }
delta() { python -c "import sys; a,b=float('$1' if '$1'!='NaN' else 0),float('$2' if '$2'!='NaN' else 0); print(round(b-a,1))"; }

# Pin a deployment to N replicas for an experiment (HPA min=max=N); unpin restores the manifest
pin() { k patch hpa "$1" --type=merge -p "{\"spec\":{\"minReplicas\":$2,\"maxReplicas\":$2}}" >/dev/null; }
unpin_all() { kubectl apply -k k8s/apps >/dev/null; }
wait_replicas() { # <deploy> <n>
  for _ in $(seq 1 90); do
    [ "$(k get deploy "$1" -o jsonpath='{.status.readyReplicas}')" = "$2" ] && return 0; sleep 2
  done; echo "timeout waiting for $1=$2" >&2
}

# ---------------------------------------------------------------- E1: caching
e1() {
  local S=results/summary-e1.md
  defaults; warmup
  echo "# E1 caching (Zipf s=1.1, 400 RPS, mix results 70 / poll 20 / vote 10)" > $S
  echo "$ROW_HEADER" >> $S
  local stats="| layout | rep | results p50 | results p99 | poll p99 | L1 hit % | L2 hit % | DB loads/s |
|---|---|---|---|---|---|---|---|"
  for rep in $(seq 1 "$REPS"); do
    for mode in none redis l1; do
      admin_all vote-service 8081 /admin/cache "{\"mode\":\"$mode\",\"l1_ttl_ms\":1000,\"coalesce\":true}"
      admin_all poll-service 8081 /admin/cache "{\"mode\":\"$mode\",\"l1_ttl_ms\":60000,\"coalesce\":true}"
      sleep 5
      local l1h0 l1m0 l2h0 l2m0 db0 l1h1 l1m1 l2h1 l2m1 db1
      l1h0=$(psum 'cache_gets_total{level="l1",result="hit"}'); l1m0=$(psum 'cache_gets_total{level="l1",result="miss"}')
      l2h0=$(psum 'cache_gets_total{level="l2",result=~"hit.*"}'); l2m0=$(psum 'cache_gets_total{level="l2",result="miss"}')
      db0=$(psum 'cache_gets_total{level="db"}')
      log "E1 $mode rep $rep"
      k6run "e1-$mode-r$rep" 0 -e SCENARIO=constant -e RATE=400 -e DURATION=60s -e MIX=results=70,poll=20,vote=10 >> $S
      sleep 6   # one more Prometheus scrape
      l1h1=$(psum 'cache_gets_total{level="l1",result="hit"}'); l1m1=$(psum 'cache_gets_total{level="l1",result="miss"}')
      l2h1=$(psum 'cache_gets_total{level="l2",result=~"hit.*"}'); l2m1=$(psum 'cache_gets_total{level="l2",result="miss"}')
      db1=$(psum 'cache_gets_total{level="db"}')
      stats="$stats
$(python - "$mode" "$rep" "results/e1-$mode-r$rep.json" "$l1h0" "$l1h1" "$l1m0" "$l1m1" "$l2h0" "$l2h1" "$l2m0" "$l2m1" "$db0" "$db1" <<'PY'
import json, sys
mode, rep, path, *v = sys.argv[1:]
v = [0.0 if x == 'NaN' else float(x) for x in v]
l1h, l1m, l2h, l2m, db = v[1]-v[0], v[3]-v[2], v[5]-v[4], v[7]-v[6], v[9]-v[8]
m = json.load(open(path))['metrics']
g = lambda k, q: m.get(k, {}).get('values', {}).get(q, float('nan'))
pct = lambda a, b: f"{100*a/(a+b):.1f}" if a + b > 0 else "-"
print(f"| {mode} | {rep} | {g('lat_results','p(50)'):.1f} | {g('lat_results','p(99)'):.1f} | {g('lat_poll','p(99)'):.1f} "
      f"| {pct(l1h,l1m)} | {pct(l2h,l2m)} | {db/60:.1f} |")
PY
)"
    done
  done
  echo -e "\n$stats" >> $S

  # E1b stampede: Redis only (no L1), every request on hot poll 1, its counts key deleted every second
  echo -e "\n## E1b stampede: 300 RPS on poll 1, key deleted every 1 s, mode=redis\n" >> $S
  echo "| coalesce | DB loads during run | DB loads per deletion | results p99 ms |
|---|---|---|---|" >> $S
  for co in false true; do
    admin_all vote-service 8081 /admin/cache "{\"mode\":\"redis\",\"l1_ttl_ms\":1000,\"coalesce\":$co}"
    local d0 d1 dels=0
    d0=$(psum 'cache_gets_total{cache="results",level="db"}')
    k6 run --quiet -e NAME="e1b-coalesce-$co" -e SCENARIO=constant -e RATE=300 -e DURATION=40s -e HOT_POLL=1 \
      -e MIX=results=100 loadtest/sis4.js > "results/e1b-coalesce-$co.log" 2>&1 &
    local kp=$!
    sleep 5
    while kill -0 $kp 2>/dev/null; do redis_cli DEL poll:1:counts >/dev/null; dels=$((dels+1)); sleep 1; done
    sleep 6
    d1=$(psum 'cache_gets_total{cache="results",level="db"}')
    python - "$co" "$d0" "$d1" "$dels" "results/e1b-coalesce-$co.json" >> $S <<'PY'
import json, sys
co, d0, d1, dels, path = sys.argv[1:]
loads = float(d1) - float(d0)
p99 = json.load(open(path))['metrics']['lat_results']['values']['p(99)']
print(f"| {co} | {loads:.0f} | {loads/max(1,int(dels)):.1f} | {p99:.1f} |")
PY
  done
  defaults

  # E1c Redis outage under load: timeline (breaker opens, DB takes the load, cache rebuilt after)
  log "E1c Redis outage"
  TIMELINE=1 k6run e1c-redis-down 100 -e SCENARIO=constant -e RATE=300 -e DURATION=90s >/dev/null &
  local kp=$!
  sleep 25; k scale deploy/redis --replicas=0 >/dev/null; log "redis down"
  sleep 30; k scale deploy/redis --replicas=1 >/dev/null; log "redis back"
  wait $kp
  python loadtest/timeline.py results/e1c-redis-down >/dev/null
  echo -e "\n## E1c Redis down from t=25 s to t=55 s (300 RPS mixed)\n$ROW_HEADER\n$(cat results/e1c-redis-down.row)" >> $S
  echo "Timeline: results/e1c-redis-down.png" >> $S
  log "E1 done -> $S"
}

# ---------------------------------------------------------------- E2: Kafka
# crash_test <name> <setup-cmd> <trigger-cmd>: votes on 20 fresh polls, crash mid-run, compare Redis to Postgres
make_test_polls() { # 20 fresh polls -> "id:optA:optB ..." (creation also warms their Redis counters)
  local out=() r i
  for i in $(seq 1 20); do
    r=$(curl -s -X POST localhost:8080/v1/polls -H 'Content-Type: application/json' -H 'X-User-Id: 99' \
      -H "Idempotency-Key: $(python -c 'import uuid;print(uuid.uuid4())')" -d '{"question":"crash test","options":["a","b"]}')
    out+=("$(echo "$r" | python -c 'import sys,json;p=json.load(sys.stdin);print(f"{p[\"poll_id\"]}:{p[\"options\"][0][\"option_id\"]}:{p[\"options\"][1][\"option_id\"]}")')")
  done
  echo "${out[*]}"
}
compare_counts() { # <id:a:b ...> -> "db redis"
  local db=0 rd=0 id c ids
  ids=$(for x in "$@"; do echo "${x%%:*}"; done)
  db=$(psql_q "SELECT count(*) FROM votes WHERE poll_id IN ($(echo $ids | tr ' ' ','))")
  for id in $ids; do
    c=$(redis_cli HVALS "poll:$id:counts" | awk '{s+=$1} END{print s+0}'); rd=$((rd + c))
  done
  echo "$db $rd"
}
wait_drained() {
  for _ in $(seq 1 60); do
    local depth lag
    depth=$(psql_q "SELECT count(*) FROM outbox"); lag=$(consumer_lag)
    [ "$depth" = 0 ] && [ "$lag" = 0 ] && return 0; sleep 2
  done; echo "not drained (outbox=$depth lag=$lag)" >&2
}
# crash_test <name> <vote-service env> <counter-service env> <trigger>
# Settings go in as Deployment env (not runtime switches): they must survive the very restart the
# crash causes. Reconciler off everywhere, otherwise it would repair the errors being counted.
crash_test() {
  local name=$1 venv=$2 cenv=$3 trigger=$4
  k set env deploy/vote-service RECONCILER_ENABLED=false $venv >/dev/null
  k set env deploy/counter-service $cenv >/dev/null
  wait_ready vote-service counter-service; wait_replicas vote-service 1; sleep 10
  local polls; polls=$(make_test_polls)
  local dup0 app0; dup0=$(psum 'counter_events_total{result="duplicate"}'); app0=$(psum 'counter_events_total{result="applied"}')
  local r0; r0=$(k get pods -l 'app in (vote-service,counter-service)' -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | awk '{s+=$1} END{print s+0}')
  k6 run --quiet -e NAME="$name" -e SCENARIO=constant -e RATE=200 -e DURATION=40s -e MIX=vote=100 \
    -e TEST_POLLS="$polls" loadtest/sis4.js > "results/$name.log" 2>&1 &
  local kp=$!
  sleep 12; eval "$trigger"; log "$name: crash triggered"
  wait $kp
  wait_ready vote-service counter-service; wait_drained; sleep 8
  local db rd; read -r db rd < <(compare_counts $polls)
  local dup1 app1; dup1=$(psum 'counter_events_total{result="duplicate"}'); app1=$(psum 'counter_events_total{result="applied"}')
  local r1; r1=$(k get pods -l 'app in (vote-service,counter-service)' -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | awk '{s+=$1} END{print s+0}')
  printf '| %s | %s | %s | %s | %s | %s | %s | %s |\n' "$name" "$db" "$rd" "$((rd > db ? rd - db : 0))" "$((db > rd ? db - rd : 0))" \
    "$(delta "$dup0" "$dup1")" "$(delta "$app0" "$app1")" "$((r1 - r0))"
}
e2() {
  local S=results/summary-e2.md
  defaults; warmup
  echo "# E2 Kafka / outbox" > $S
  echo -e "\n## E2a write bill: votes only, 300 RPS, 60 s\n$ROW_HEADER" >> $S
  for rep in $(seq 1 "$REPS"); do
    for mode in dual-write outbox; do
      admin_all vote-service 8081 /admin/votes "{\"counter_mode\":\"$mode\",\"reconciler\":true}"
      log "E2a $mode rep $rep"
      k6run "e2a-$mode-r$rep" 0 -e SCENARIO=constant -e RATE=300 -e DURATION=60s -e MIX=vote=100 >> $S
    done
  done
  echo -e "\nCounter staleness (vote commit -> +1 visible in Redis), last 5 min:" >> $S
  for q in 0.5 0.95 0.99; do
    echo "- p${q#0.}: $(prom_q "histogram_quantile($q, sum by (le) (rate(counter_event_staleness_seconds_bucket[5m])))") s" >> $S
  done
  echo "- outbox relay batch p99: $(prom_q 'histogram_quantile(0.99, sum by (le) (rate(outbox_batch_seconds_bucket[5m])))') s" >> $S

  echo -e "\n## E2c crash tests (reconciler off; 200 votes/s for 40 s on 20 fresh polls)\n" >> $S
  echo "| test | votes in Postgres | sum of Redis counters | double-counted | lost | duplicates dropped by consumer | applied | container restarts |
|---|---|---|---|---|---|---|---|" >> $S
  pin vote-service 1; pin counter-service 1
  local CRASH='{"latency_ms":0,"latency_rate":0,"fail_rate":0,"fail_after_rate":0,"crash_at":'
  crash_test e2c-dualwrite-crash-after-commit COUNTER_MODE=dual-write COUNTER_DEDUPE=true \
    "admin_all vote-service 8081 /admin/chaos '${CRASH}\"after_commit\"}'" >> $S
  crash_test e2c-outbox-crash-after-commit COUNTER_MODE=outbox COUNTER_DEDUPE=true \
    "admin_all vote-service 8081 /admin/chaos '${CRASH}\"after_commit\"}'" >> $S
  crash_test e2c-relay-crash-after-send-dedupe-off COUNTER_MODE=outbox COUNTER_DEDUPE=false \
    "admin_all vote-service 8081 /admin/chaos '${CRASH}\"relay_after_send\"}'" >> $S
  crash_test e2c-relay-crash-after-send-dedupe-on COUNTER_MODE=outbox COUNTER_DEDUPE=true \
    "admin_all vote-service 8081 /admin/chaos '${CRASH}\"relay_after_send\"}'" >> $S
  crash_test e2c-consumer-crash-before-commit-dedupe-off COUNTER_MODE=outbox COUNTER_DEDUPE=false \
    "admin_all counter-service 8081 /admin/counter '{\"dedupe\":false,\"crash_after_apply\":true}'" >> $S
  crash_test e2c-consumer-crash-before-commit-dedupe-on COUNTER_MODE=outbox COUNTER_DEDUPE=true \
    "admin_all counter-service 8081 /admin/counter '{\"dedupe\":true,\"crash_after_apply\":true}'" >> $S
  k set env deploy/vote-service RECONCILER_ENABLED- COUNTER_MODE- >/dev/null
  k set env deploy/counter-service COUNTER_DEDUPE- >/dev/null
  unpin_all; wait_ready vote-service counter-service
  defaults

  # E2d broker loss under vote load: 1 of 3 down, then 2 of 3 down, then all back
  log "E2d broker loss"
  echo -e "\n## E2d broker loss (votes 200 RPS, 150 s): t=20 kafka-2 down, t=50 kafka-1 down, t=90 both back\n" >> $S
  TIMELINE=1 k6run e2d-brokers 160 -e SCENARIO=constant -e RATE=200 -e DURATION=150s -e MIX=vote=100 > /dev/null &
  local kp=$! peak=0 d
  sleep 20; k scale sts/kafka --replicas=2 >/dev/null; log "kafka-2 down"
  for _ in $(seq 1 15); do d=$(psql_q "SELECT count(*) FROM outbox"); [ "$d" -gt "$peak" ] && peak=$d; sleep 2; done
  local peak1=$peak; peak=0
  k scale sts/kafka --replicas=1 >/dev/null; log "kafka-1 down (ISR < min.insync.replicas)"
  for _ in $(seq 1 20); do d=$(psql_q "SELECT count(*) FROM outbox"); [ "$d" -gt "$peak" ] && peak=$d; sleep 2; done
  k scale sts/kafka --replicas=3 >/dev/null; local back; back=$(date +%s); log "brokers back"
  for _ in $(seq 1 120); do d=$(psql_q "SELECT count(*) FROM outbox"); [ "$d" -le 10 ] && break; sleep 2; done
  local drain=$(( $(date +%s) - back ))
  wait $kp
  python loadtest/timeline.py results/e2d-brokers >/dev/null
  echo "$ROW_HEADER
$(cat results/e2d-brokers.row)

- outbox peak with 1 broker down: $peak1 rows (writes continue: ISR 2 >= min.isr 2)
- outbox peak with 2 brokers down: $peak rows (producer gets NOT_ENOUGH_REPLICAS; votes keep returning 201)
- outbox drained ${drain} s after the brokers were back (includes broker restart + ISR catch-up)
- timeline: results/e2d-brokers.png" >> $S

  # E2e poison message
  local dlt0 dlt1 app0 app1
  dlt0=$(psum counter_dlt_published_total); app0=$(psum 'counter_events_total{result="applied"}')
  admin_post counter-service 8081 /admin/poison >/dev/null
  k6 run --quiet -e NAME=e2e-after-poison -e SCENARIO=constant -e RATE=100 -e DURATION=15s -e MIX=vote=100 loadtest/sis4.js >/dev/null 2>&1
  sleep 8
  dlt1=$(psum counter_dlt_published_total); app1=$(psum 'counter_events_total{result="applied"}')
  echo -e "\n## E2e poison message\n- published to poll.votes.v1.dlt: $(delta "$dlt0" "$dlt1")\n- events applied after the poison (partition not blocked): $(delta "$app0" "$app1")" >> $S
  log "E2 done -> $S"
}

# ---------------------------------------------------------------- E3: resilience
gw_metric_delta_run() { # name, then k6 args: prints row + attempts/call
  local name=$1; shift
  local a0 c0 a1 c1
  a0=$(psum 'gateway_backend_attempt_seconds_count{method="cast_vote"}'); c0=$(psum 'gateway_backend_call_seconds_count{method="cast_vote"}')
  k6run "$name" 0 "$@" >/dev/null
  sleep 6
  a1=$(psum 'gateway_backend_attempt_seconds_count{method="cast_vote"}'); c1=$(psum 'gateway_backend_call_seconds_count{method="cast_vote"}')
  python - "$name" "$a0" "$a1" "$c0" "$c1" "results/$name.json" <<'PY'
import json, sys
name, a0, a1, c0, c1, path = sys.argv[1:]
f = lambda x: 0.0 if x == 'NaN' else float(x)
att, calls = f(a1) - f(a0), f(c1) - f(c0)
m = json.load(open(path))['metrics']
v = lambda k, q: m.get(k, {}).get('values', {}).get(q, float('nan'))
cnt = lambda k: m.get(k, {}).get('values', {}).get('count', 0)
print(f"| {name} | {v('lat_vote','p(50)'):.1f} | {v('lat_vote','p(99)'):.1f} | {100*v('ok_vote','rate'):.1f}% "
      f"| {v('lat_results','p(99)'):.1f} | {100*v('ok_results','rate'):.1f}% | {100*v('ok_poll','rate'):.1f}% "
      f"| {att/max(calls,1):.2f} | {att:.0f} | {cnt('degraded')} | {cnt('rejected')} |")
PY
}
E3_HEADER='| run | vote p50 | vote p99 | vote ok | results p99 | results ok | poll ok | backend attempts/call | backend attempts | degraded (stale) | rejected |
|---|---|---|---|---|---|---|---|---|---|---|'
chaos_vote() { admin_all vote-service 8081 /admin/chaos "$1"; }
# res <breaker> <bulkhead> <vote_bulkhead> <retry_budget> <max_inflight>
res() {
  admin_all gateway 8080 /admin/resilience "{\"circuit_breaker\":$1,\"bulkhead\":$2,\"vote_bulkhead\":$3,\"poll_bulkhead\":32,\"retry_budget\":$4,\"retry_ratio\":0.1,\"rate_limit\":true,\"votes_per_second\":5,\"vote_burst\":10,\"stale_fallback\":true,\"max_inflight\":$5}"
}
e3() {
  local S=results/summary-e3.md
  defaults; warmup
  echo "# E3 resilience (300 RPS, default mix, chaos injected into vote-service)" > $S

  echo -e "\n## E3a vote-service hard down (fail_rate=1): circuit breaker + stale fallback\n$E3_HEADER" >> $S
  for cb in false true; do
    res $cb true 64 true 400
    chaos_vote '{"latency_ms":0,"latency_rate":0,"fail_rate":1,"fail_after_rate":0}'
    gw_metric_delta_run "e3a-down-breaker-$cb" -e SCENARIO=constant -e RATE=300 -e DURATION=40s >> $S
    chaos_vote '{"latency_ms":0,"latency_rate":0,"fail_rate":0,"fail_after_rate":0}'; sleep 8
  done

  echo -e "\n## E3b vote-service slow (500 ms) with a 1 s gateway deadline and max_inflight=60: bulkhead\n$E3_HEADER" >> $S
  admin_all gateway 8080 /admin/settings '{"protocol":"grpc","deadline_ms":1000,"attempt_timeout_ms":0,"max_attempts":3,"base_backoff_ms":10,"max_backoff_ms":50,"jitter":true,"retry_on_deadline":false}'
  for bh in false true; do
    res true $bh 16 true 60
    chaos_vote '{"latency_ms":500,"latency_rate":1,"fail_rate":0,"fail_after_rate":0}'
    gw_metric_delta_run "e3b-slow-bulkhead-$bh" -e SCENARIO=constant -e RATE=300 -e DURATION=40s -e MIX=results=50,vote=40,poll=10 >> $S
    chaos_vote '{"latency_ms":0,"latency_rate":0,"fail_rate":0,"fail_after_rate":0}'; sleep 5
  done
  admin_all gateway 8080 /admin/settings '{"protocol":"grpc","deadline_ms":250,"attempt_timeout_ms":0,"max_attempts":3,"base_backoff_ms":10,"max_backoff_ms":50,"jitter":true,"retry_on_deadline":false}'

  echo -e "\n## E3c 60 % of vote calls fail (transient): retry budget (breaker off to isolate retries)\n$E3_HEADER" >> $S
  for rb in false true; do
    res false true 64 $rb 400
    chaos_vote '{"latency_ms":0,"latency_rate":0,"fail_rate":0.6,"fail_after_rate":0}'
    gw_metric_delta_run "e3c-retrybudget-$rb" -e SCENARIO=constant -e RATE=300 -e DURATION=40s >> $S
    chaos_vote '{"latency_ms":0,"latency_rate":0,"fail_rate":0,"fail_after_rate":0}'; sleep 5
  done
  defaults

  echo -e "\n## E3d one user sends 50 votes/s (limit 5/s, burst 10)\n$ROW_HEADER" >> $S
  k6run e3d-ratelimit 0 -e SCENARIO=constant -e RATE=50 -e DURATION=30s -e MIX=vote=100 -e USER_MODE=single >> $S

  # E3e breaker timeline: down for 30 s, then healthy: open -> half-open -> closed
  log "E3e breaker timeline"
  TIMELINE=1 k6run e3e-breaker-timeline 90 -e SCENARIO=constant -e RATE=300 -e DURATION=80s >/dev/null &
  local kp=$!
  sleep 20; chaos_vote '{"latency_ms":0,"latency_rate":0,"fail_rate":1,"fail_after_rate":0}'
  sleep 30; chaos_vote '{"latency_ms":0,"latency_rate":0,"fail_rate":0,"fail_after_rate":0}'
  wait $kp; python loadtest/timeline.py results/e3e-breaker-timeline >/dev/null
  echo -e "\n## E3e vote-service down t=20..50 s: timeline results/e3e-breaker-timeline.png\n$ROW_HEADER\n$(cat results/e3e-breaker-timeline.row)" >> $S
  defaults
  log "E3 done -> $S"
}

# ---------------------------------------------------------------- E4: Kubernetes / HPA
pod_rps() { # requests/s per vote-service pod over the last 30 s (gRPC calls = CPU proxy: votes+results)
  prom_q 'sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="polls",container="app",pod=~"vote-service.*"}[30s]))'
}
e4() {
  local S=results/summary-e4.md
  defaults
  echo "# E4 Kubernetes" > $S

  log "E4a step test (HPA from 1 replica)"
  unpin_all; sleep 70   # let replicas settle back to the minimum
  TIMELINE=1 k6run e4a-step 560 -e SCENARIO=step -e STEPS=150:60s,300:60s,450:60s,600:60s,750:60s,900:60s,1050:60s >/dev/null
  python loadtest/timeline.py results/e4a-step > /dev/null
  k get events --sort-by=.lastTimestamp | grep -E "SuccessfulRescale|Scheduled|Started|Killing" > results/e4a-step-events.txt
  echo -e "\n## E4a step load 150 -> 1050 RPS (60 s each), HPA min 1\n$ROW_HEADER\n$(cat results/e4a-step.row)\n\nTimeline: results/e4a-step.png, per-window: results/e4a-step-timeline.csv" >> $S
  # time-to-ready of the pods the HPA created
  echo -e "\nPod start (created -> Ready), pods created by the HPA:\n" >> $S
  k get pods -o json | python -c "
import json,sys
from datetime import datetime as D
f=lambda s: D.strptime(s,'%Y-%m-%dT%H:%M:%SZ')
for p in json.load(sys.stdin)['items']:
    app=p['metadata']['labels'].get('app','')
    if app not in ('gateway','poll-service','vote-service','counter-service'): continue
    c=[x for x in p['status'].get('conditions',[]) if x['type']=='Ready' and x['status']=='True']
    if c: print(f\"- {p['metadata']['name']}: {(f(c[0]['lastTransitionTime'])-f(p['metadata']['creationTimestamp'])).seconds} s\")
" >> $S

  log "E4b maxConnectionAge: vote-service 1 -> 3 replicas under load"
  echo -e "\n## E4b gRPC load spreading after scale-out (vote-service 1 -> 3 pods at t=20 s)\n" >> $S
  echo "| max connection age | CPU cores per vote pod 60 s after scale-out |
|---|---|" >> $S
  for age in 0 30000; do
    k set env deploy/vote-service GRPC_MAX_CONNECTION_AGE_MS=$age >/dev/null; pin vote-service 1
    k rollout status deploy/vote-service --timeout=300s >/dev/null; wait_replicas vote-service 1
    k rollout restart deploy/gateway >/dev/null; k rollout status deploy/gateway --timeout=300s >/dev/null
    k6run "e4b-age-$age" 0 -e SCENARIO=constant -e RATE=400 -e DURATION=100s >/dev/null &
    local kp=$!
    sleep 20; pin vote-service 3; wait_replicas vote-service 3; sleep 60
    echo "| $age ms | $(pod_rps) |" >> $S
    wait $kp
  done
  k set env deploy/vote-service GRPC_MAX_CONNECTION_AGE_MS- >/dev/null; unpin_all
  k rollout status deploy/vote-service --timeout=300s >/dev/null

  log "E4c rolling restart under load"
  echo -e "\n## E4c rollout restart of vote-service + gateway under 300 RPS\n$ROW_HEADER" >> $S
  for variant in with-prestop without-prestop; do
    if [ $variant = without-prestop ]; then
      for d in vote-service gateway; do
        k patch deploy $d --type=json -p '[{"op":"remove","path":"/spec/template/spec/containers/0/lifecycle"}]' >/dev/null
      done
    else
      unpin_all
    fi
    wait_ready vote-service gateway; sleep 20
    k6run "e4c-rollout-$variant" 0 -e SCENARIO=constant -e RATE=300 -e DURATION=90s >> $S &
    local kp=$!
    sleep 15; k rollout restart deploy/vote-service deploy/gateway >/dev/null
    wait $kp
  done
  unpin_all; wait_ready vote-service gateway

  log "E4d CPU limit vs none"
  echo -e "\n## E4d CPU limit 500m vs none (vote-service + gateway pinned to 1 pod, 400 RPS)\n$ROW_HEADER" >> $S
  echo "" > results/e4d-throttle.txt
  pin vote-service 1; pin gateway 1
  for lim in none 500m; do
    [ $lim != none ] && k set resources deploy/vote-service deploy/gateway --limits=cpu=$lim >/dev/null
    wait_ready vote-service gateway; wait_replicas vote-service 1; sleep 15
    k6run "e4d-cpu-$lim" 0 -e SCENARIO=constant -e RATE=400 -e DURATION=60s >> $S
    sleep 6
    echo "$lim throttled_pct=$(prom_q '100 * sum(rate(container_cpu_cfs_throttled_periods_total{namespace="polls",container="app",pod=~"(vote-service|gateway).*"}[1m])) / clamp_min(sum(rate(container_cpu_cfs_periods_total{namespace="polls",container="app",pod=~"(vote-service|gateway).*"}[1m])),1)')" >> results/e4d-throttle.txt
  done
  # `kubectl apply` does not remove a field it never set: drop the CPU limit explicitly
  for d in vote-service gateway; do
    k patch deploy $d --type=json -p '[{"op":"remove","path":"/spec/template/spec/containers/0/resources/limits/cpu"}]' >/dev/null
  done
  echo -e "\nCFS throttled periods: $(tr '\n' ' ' < results/e4d-throttle.txt)" >> $S
  unpin_all; wait_ready vote-service gateway
  log "E4 done -> $S"
}

# ---------------------------------------------------------------- E5: bottleneck
e5() {
  local S=results/summary-e5.md
  local KNEE=${KNEE:-600}
  defaults
  echo "# E5 bottleneck analysis" > $S
  log "E5a USL: closed loop, 200 VUs, gateway+vote+poll pinned to N replicas"
  echo -e "\n## E5a throughput X(N), closed loop 200 VUs, 45 s\n$ROW_HEADER" >> $S
  for n in 1 2 3; do
    pin gateway $(( n < 2 ? n : 2 )); pin vote-service $n; pin poll-service $(( n < 2 ? n : 2 ))
    wait_replicas vote-service $n; sleep 20
    k6run "e5a-usl-n$n" 0 -e SCENARIO=closed -e VUS=200 -e DURATION=45s >> $S
  done
  unpin_all
  python - >> $S <<'PY'
import json
X = []
for n in (1, 2, 3):
    m = json.load(open(f"results/e5a-usl-n{n}.json"))["metrics"]
    X.append(m["http_reqs"]["values"]["rate"] * m["ok"]["values"]["rate"])
lam = X[0]
# USL: X(N) = lam*N / (1 + s(N-1) + k N(N-1)); two unknowns, two equations (N=2, N=3)
import numpy as np
A = np.array([[1, 2], [2, 6]], dtype=float)           # rows: (N-1, N(N-1)) for N=2,3
b = np.array([lam * 2 / X[1] - 1, lam * 3 / X[2] - 1])
s, k = np.linalg.solve(A, b)
print(f"\nGood throughput X(1..3) = {', '.join(f'{x:.0f}' for x in X)} req/s")
print(f"USL fit: sigma (contention) = {s:.3f}, kappa (coherency) = {k:.4f}")
if k > 0:
    nmax = ((1 - s) / k) ** 0.5
    print(f"Peak at N* = sqrt((1-sigma)/kappa) = {nmax:.1f} replicas, X(N*) = {lam*nmax/(1+s*(nmax-1)+k*nmax*(nmax-1)):.0f} req/s")
PY

  log "E5b profile at the knee ($KNEE RPS, HPA free)"
  k6run e5b-knee 100 -e SCENARIO=constant -e RATE=$KNEE -e DURATION=100s >/dev/null &
  local kp=$!
  sleep 40
  for app in gateway vote-service poll-service; do
    local port=8081; [ $app = gateway ] && port=8080
    local ip; ip=$(pod_ips $app | head -1)
    k exec deploy/toolbox -- curl -s -m 60 "http://$ip:$port/admin/profile?seconds=30&top=12" > "results/e5b-profile-$app.json" &
  done
  psql_q "SELECT wait_event_type, wait_event, count(*) FROM pg_stat_activity WHERE datname='polls' AND state='active' GROUP BY 1,2 ORDER BY 3 DESC" > results/e5b-pg-waits.txt
  kubectl top pods -n polls > results/e5b-top-pods.txt; kubectl top node > results/e5b-top-node.txt
  wait
  psql_q "SELECT calls, round(mean_exec_time::numeric,2) AS mean_ms, round(total_exec_time::numeric) AS total_ms, left(query, 90) FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 8" > results/e5b-pg-top.txt
  echo -e "\n## E5b at $KNEE RPS\n$ROW_HEADER\n$(cat results/e5b-knee.row)\n" >> $S
  echo -e "kubectl top node:\n\`\`\`\n$(cat results/e5b-top-node.txt)\n\`\`\`\nkubectl top pods:\n\`\`\`\n$(cat results/e5b-top-pods.txt)\n\`\`\`" >> $S
  echo -e "Postgres active backends by wait event:\n\`\`\`\n$(cat results/e5b-pg-waits.txt)\n\`\`\`\nTop statements:\n\`\`\`\n$(cat results/e5b-pg-top.txt)\n\`\`\`" >> $S
  for app in gateway vote-service poll-service; do
    echo -e "\nJFR $app:\n\`\`\`json\n$(python -m json.tool results/e5b-profile-$app.json 2>/dev/null || cat results/e5b-profile-$app.json)\n\`\`\`" >> $S
  done
  log "E5 done -> $S"
}

case "${1:-all}" in
  e1) e1 ;; e2) e2 ;; e3) e3 ;; e4) e4 ;; e5) e5 ;;
  all) e1; e2; e3; e4; e5 ;;
  *) echo "usage: $0 e1|e2|e3|e4|e5|all"; exit 1 ;;
esac
