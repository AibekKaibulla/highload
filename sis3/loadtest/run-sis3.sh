#!/usr/bin/env bash
# SIS #3 staged benchmark: one variable at a time on 50k polls / 100k options / 500k votes.
#   bash loadtest/run-sis3.sh            # everything (~75 min), writes results/summary.md
#   bash loadtest/run-sis3.sh s0 s1      # only some steps
# Steps: s0 baseline (SIS2 schema) | s1 +indexes | s2 +partitioning | s3 +read replica
#        s4 +PgBouncer | lag (stale read + fixes) | commit (sync vs async) | pool (5/20/100 +-PgBouncer)
# Every measurement runs REPS times; the row shown is the run with the median p99, plus the p99 range.
set -u
cd "$(dirname "$0")/.."
mkdir -p results

DUR=${DUR:-20s}
REPS=${REPS:-3}
R_READ=${R_READ:-500}   # results_miss / list_creator / list
R_VOTE=${R_VOTE:-600}
R_MIX=${R_MIX:-600}
R_POOL=${R_POOL:-800}
PAUSE=${PAUSE:-5}       # seconds between runs, so one run's backlog does not leak into the next
# k6 runs on the host by default (K6=docker: in a container on the compose network).
# Measured: the container variant was noisier (k6 then takes CPU from the same VM as the services).
K6=${K6:-local}
NET=${NET:-sis3_default}

PG="docker compose exec -T postgres-primary psql -U polls -d polls -v ON_ERROR_STOP=1 -q"
PGR="docker compose exec -T postgres-replica psql -U polls -d polls -q"
DIRECT_P=jdbc:postgresql://postgres-primary:5432/polls
DIRECT_R=jdbc:postgresql://postgres-replica:5432/polls
BOUNCER_P=jdbc:postgresql://pgbouncer-primary:5432/polls
BOUNCER_R=jdbc:postgresql://pgbouncer-replica:5432/polls

log() { echo "[$(date +%H:%M:%S)] $*"; }

# (Re)start the two services with a DB configuration, wait until healthy, warm the JVMs up.
services() { # primary_url replica_url replica_enabled pool_size
  export DB_PRIMARY_URL=$1 DB_REPLICA_URL=$2 DB_REPLICA_ENABLED=$3
  export HIKARI_MAX_POOL_SIZE=${4:-10} HIKARI_REPLICA_POOL_SIZE=10
  docker compose up -d --no-deps poll-service vote-service >/dev/null 2>&1
  sleep 5
  for p in 8091 8092; do until curl -sf localhost:$p/actuator/health >/dev/null; do sleep 2; done; done
  sleep 3
  # JIT warm-up: a fresh JVM is slow for ~1 min (seen in SIS #2), so warm every path, votes included.
  k6run -e OP=mixed -e RATE=400 -e DURATION=60s -e NAME=warmup >/dev/null 2>&1
  k6run -e OP=vote -e RATE=600 -e DURATION=20s -e NAME=warmup >/dev/null 2>&1
}

k6run() { # k6 arguments; prints the summary row
  if [ "$K6" = docker ]; then
    MSYS_NO_PATHCONV=1 docker run --rm --network $NET -v "$(pwd -W 2>/dev/null || pwd)":/work -w /work \
      grafana/k6:0.54.0 run -q -e POLL_URL=http://poll-service:8081 -e VOTE_URL=http://vote-service:8081 \
      "$@" loadtest/bench-db.js
  else
    k6 run -q "$@" loadtest/bench-db.js
  fi
}

bench() { # name op rate -> the row of the run with the median p99, plus "p99 min-max" over REPS runs
  local rows="" k
  : > results/$1.log
  for k in $(seq $REPS); do
    sleep $PAUSE
    rows+="$(k6run -e NAME=$1 -e OP=$2 -e RATE=$3 -e DURATION=$DUR 2>>results/$1.log | grep '^|')"$'\n'
  done
  printf '%s' "$rows" | sort -t'|' -k6,6g | awk -F'|' '
    { a[NR] = $0; p = $6; gsub(/ /, "", p); if (NR == 1) lo = p; hi = p }
    END { printf "%s %s-%s |\n", a[int((NR + 1) / 2)], lo, hi }'
}

# Average wait for a connection from vote-service's primary Hikari pool (ms), from two metric snapshots.
acquire() { curl -s localhost:8092/actuator/prometheus | tr -d '\r' \
  | awk '/^hikaricp_connections_acquire_seconds_sum\{.*pool="hikari-primary"/{s=$2}
         /^hikaricp_connections_acquire_seconds_count\{.*pool="hikari-primary"/{c=$2} END{printf "%s %s", s, c}'; }
acquire_ms() { # "sum0 count0" "sum1 count1"
  echo "$1 $2" | awk '{ d = $4 - $2; if (d > 0) printf "%.1f", ($3 - $1) / d * 1000; else printf "-" }'
}

backends() { # client connections to the primary right now
  $PG -At -c "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'" 2>/dev/null | tr -d '\r'
}

TOP_SQL="SELECT calls, round(mean_exec_time::numeric, 3) AS mean_ms, round((100.0 * shared_blks_hit
  / nullif(shared_blks_hit + shared_blks_read, 0))::numeric, 1) AS hit_pct,
  round(shared_blks_hit::numeric / nullif(calls, 0), 1) AS blks_per_call, left(regexp_replace(query, '\s+', ' ', 'g'), 110) AS query
  FROM pg_stat_statements WHERE calls > 50 ORDER BY total_exec_time DESC LIMIT 8"
IDX_SQL="SELECT relname, indexrelname, idx_scan, pg_size_pretty(pg_relation_size(indexrelid)) AS size
  FROM pg_stat_user_indexes WHERE relname NOT LIKE 'votes\_p%' OR indexrelname LIKE 'votes\_p00%' ORDER BY relname, indexrelname"

# Load the same 5 workloads, then save plans, top statements and index usage for this stage.
stage() { # name
  log "stage $1"
  $PG -c "SELECT pg_stat_statements_reset(), pg_stat_reset(), pg_stat_reset_shared('wal')" >/dev/null
  $PGR -c "SELECT pg_stat_statements_reset()" >/dev/null 2>&1
  {
    bench "$1-results" results_miss $R_READ
    bench "$1-creator" list_creator $R_READ
    bench "$1-list" list $R_READ
    bench "$1-vote" vote $R_VOTE
    bench "$1-mixed" mixed $R_MIX
  } | tee results/$1.rows
  $PG -c "$TOP_SQL" > results/statements-$1.txt
  $PG -c "SELECT wal_records, pg_size_pretty(wal_bytes) AS wal, wal_sync AS fsyncs,
    round((wal_sync_time / nullif(wal_sync, 0))::numeric, 2) AS ms_per_fsync FROM pg_stat_wal" >> results/statements-$1.txt
  echo "--- replica ---" >> results/statements-$1.txt
  $PGR -c "$TOP_SQL" >> results/statements-$1.txt 2>&1
  $PG -c "$IDX_SQL" > results/indexes-$1.txt
  $PG < loadtest/explain.sql > results/explain-$1.txt 2>&1
}

s0() {
  log "S0: SIS2 schema, fresh seed, direct connections, no replica routing"
  $PG -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;" >/dev/null
  $PG < db/migrations/00-base.sql >/dev/null
  log "seeding (50k polls, 100k options, 500k votes)"
  $PG < loadtest/seed.sql || { log "seed failed"; exit 1; }
  docker compose exec -T redis redis-cli FLUSHALL >/dev/null
  services $DIRECT_P $DIRECT_R false
  stage s0
}
s1() { log "S1: + indexes"; $PG < db/migrations/01-indexes.sql; stage s1; }
s2() {
  log "S2: + HASH(poll_id) x16 partitioning"
  $PG < db/migrations/02-partitioning.sql
  services $DIRECT_P $DIRECT_R false   # drop the old prepared statements
  stage s2
}
s3() { log "S3: + read replica routing"; services $DIRECT_P $DIRECT_R true; stage s3; }
s4() { log "S4: + PgBouncer (transaction mode)"; services $BOUNCER_P $BOUNCER_R true; stage s4; }

# Write -> read on an async replica with WAL replay paused: catch a stale read, then fix it twice.
lag() {
  log "replication lag test"
  local out=results/lag-test.md
  put() { curl -s -X PUT localhost:8091/admin/db-routing -H 'Content-Type: application/json' -d "$1"; }
  create() {
    curl -s -X POST localhost:8091/internal/polls -H 'Content-Type: application/json' -H 'X-User-Id: 7' \
      -d '{"question":"lag test","options":["a","b"]}' | grep -o '"poll_id":[0-9]*' | head -1 | cut -d: -f2
  }
  get() { curl -s -o /dev/null -w '%{http_code}' -H 'X-Bypass-Cache: true' localhost:8091/internal/polls/$1; }
  {
    echo "| Case | Routing settings | Write then read | Result |"
    echo "|---|---|---|---|"
    $PGR -c "SELECT pg_wal_replay_pause()" >/dev/null
    put '{"replica_enabled":true,"max_lag_ms":600000,"ryw_enabled":false}' >/dev/null
    id=$(create); code=$(get $id)
    echo "| A. replica, no protection | lag guard off, RYW off | create poll $id, read at once | HTTP $code $([ "$code" = 404 ] && echo '(STALE: poll not on replica yet)') |"
    put '{"ryw_enabled":true}' >/dev/null
    id2=$(create); code=$(get $id2)
    echo "| B. read-your-writes | lag guard off, RYW on (3 s) | create poll $id2, read at once | HTTP $code (routed to primary) |"
    put '{"ryw_enabled":false,"max_lag_ms":500}' >/dev/null
    id3=$(create); sleep 2.5; code=$(get $id3)
    lagms=$(curl -s localhost:8091/admin/db-routing | grep -o '"current_lag_ms":[0-9]*' | cut -d: -f2)
    echo "| C. lag guard | lag guard 500 ms, RYW off | create poll $id3, read after 2.5 s | HTTP $code (lag ${lagms} ms > 500, replica bypassed) |"
    $PGR -c "SELECT pg_wal_replay_resume()" >/dev/null
    sleep 2; code=$(get $id)
    echo "| D. replay resumed | defaults | read poll $id again | HTTP $code (replica caught up) |"
    put '{"max_lag_ms":500,"ryw_enabled":true}' >/dev/null
  } | tee $out
}

# Commit waits for the replica (sync) vs does not (async): the latency price of RPO = 0.
commit() {
  log "sync vs async commit"
  {
    $PG -c "ALTER SYSTEM SET synchronous_standby_names = '*'" -c "SELECT pg_reload_conf()" >/dev/null
    sleep 1
    echo "<!-- $($PG -At -c "SELECT application_name || ' ' || sync_state FROM pg_stat_replication" | tr -d '\r') -->"
    bench sync-on-vote vote $R_VOTE
    $PG -c "ALTER SYSTEM RESET synchronous_standby_names" -c "SELECT pg_reload_conf()" >/dev/null
    sleep 1
    echo "<!-- $($PG -At -c "SELECT application_name || ' ' || sync_state FROM pg_stat_replication" | tr -d '\r') -->"
    bench sync-off-vote vote $R_VOTE
  } | tee results/sync.rows
}

# Hikari pool 5 / 20 / 100 on vote-service, direct vs through PgBouncer; max primary backends during the run.
pool() {
  log "pool sweep"
  : > results/pool.rows
  for mode in direct bouncer; do
    for n in 5 20 100; do
      if [ $mode = direct ]; then services $DIRECT_P $DIRECT_R true $n; else services $BOUNCER_P $BOUNCER_R true $n; fi
      touch results/.sampling
      ( while [ -f results/.sampling ]; do backends; sleep 1; done ) > results/.backends &
      a0=$(acquire)
      row=$(bench "pool-$mode-$n" vote $R_POOL)
      a1=$(acquire)
      rm -f results/.sampling; wait
      max=$(sort -n results/.backends | tail -1)
      echo "$row $(acquire_ms "$a0" "$a1") | ${max} |" | tee -a results/pool.rows
    done
  done
  rm -f results/.backends
  services $BOUNCER_P $BOUNCER_R true 10
}

summary() {
  H="| Run (median of $REPS) | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped | p99 range ms |"
  S="|---|---|---|---|---|---|---|---|---|"
  {
    echo "# SIS #3 results ($(date '+%Y-%m-%d %H:%M'), duration $DUR per run)"
    for s in s0 s1 s2 s3 s4; do [ -f results/$s.rows ] && { echo; echo "## $s"; echo "$H"; echo "$S"; cat results/$s.rows; }; done
    [ -f results/sync.rows ] && { echo; echo "## sync vs async commit"; echo "$H"; echo "$S"; grep '^|' results/sync.rows; }
    [ -f results/pool.rows ] && { echo; echo "## pool sweep (vote at $R_POOL RPS)"; echo "${H} pool wait ms | max backends |"; echo "${S}---|---|"; cat results/pool.rows; }
    [ -f results/lag-test.md ] && { echo; echo "## replication lag"; cat results/lag-test.md; }
  } > results/summary.md
  log "written results/summary.md"
}

docker compose stop grafana prometheus >/dev/null 2>&1 # free memory for the database during benchmarks
steps=${*:-s0 s1 s2 s3 s4 lag commit pool}
for s in $steps; do $s; done
summary
