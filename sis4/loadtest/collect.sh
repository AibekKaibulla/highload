#!/usr/bin/env bash
# Samples the cluster every INTERVAL s while a load test runs:  collect.sh <out-prefix> <seconds>
# Writes <out-prefix>-cluster.csv: one row per sample with replicas, HPA CPU, node CPU/memory,
# DB / pool / Kafka / cache signals, so the bottleneck analysis can line them up with k6's timeline.
set -uo pipefail
cd "$(dirname "$0")/.."
. loadtest/k8s-lib.sh
OUT=$1; SECONDS_TOTAL=$2; INTERVAL=${INTERVAL:-5}
CSV="$OUT-cluster.csv"
echo "ts,gw_pods,poll_pods,vote_pods,counter_pods,gw_cpu_pct,poll_cpu_pct,vote_cpu_pct,counter_cpu_pct,node_cpu_m,node_mem_mi,pg_active,pg_lock_waits,pgb_cl_waiting,hikari_pending,outbox_depth,counter_p99_s,gw_inflight,results_l1_hit,results_l2_hit,results_db,throttled_pct" > "$CSV"
hpa_field() { k get hpa "$1" -o jsonpath="{.status.$2}" 2>/dev/null || echo; }
end=$(( $(date +%s) + SECONDS_TOTAL ))
while [ "$(date +%s)" -lt "$end" ]; do
  t0=$(date +%s)
  read -r node_cpu node_mem < <(kubectl top node --no-headers 2>/dev/null | awk '{gsub("m","",$2); gsub("Mi","",$4); print $2, $4}')
  pg=$(psql_q "SELECT count(*) FILTER (WHERE state='active'), count(*) FILTER (WHERE wait_event_type='Lock') FROM pg_stat_activity WHERE datname='polls'" 2>/dev/null | tr '|' ' ')
  pgb=$(k exec postgres-0 -- sh -c 'PGPASSWORD=polls psql -h pgbouncer -U polls -d pgbouncer -At -c "SHOW POOLS"' 2>/dev/null | awk -F'|' '$1=="polls"{s+=$5} END{print s+0}')
  row="$t0"
  for d in gateway poll-service vote-service counter-service; do row="$row,$(hpa_field "$d" currentReplicas)"; done
  for d in gateway poll-service vote-service counter-service; do
    row="$row,$(k get hpa "$d" -o jsonpath='{.status.currentMetrics[0].resource.current.averageUtilization}' 2>/dev/null)"
  done
  row="$row,${node_cpu:-},${node_mem:-},$(echo $pg | awk '{print $1","$2}'),${pgb:-}"
  row="$row,$(prom_q 'sum(hikaricp_connections_pending)'),$(prom_q 'max(outbox_depth)')"
  row="$row,$(prom_q 'histogram_quantile(0.99, sum by (le) (rate(counter_event_staleness_seconds_bucket[30s])))')"
  row="$row,$(prom_q 'sum(gateway_inflight)')"
  row="$row,$(prom_q 'sum(rate(cache_gets_total{cache="results",level="l1",result="hit"}[30s]))')"
  row="$row,$(prom_q 'sum(rate(cache_gets_total{cache="results",level="l2",result=~"hit.*"}[30s]))')"
  row="$row,$(prom_q 'sum(rate(cache_gets_total{cache="results",level="db"}[30s]))')"
  row="$row,$(prom_q '100 * sum(rate(container_cpu_cfs_throttled_periods_total{namespace="polls"}[30s])) / clamp_min(sum(rate(container_cpu_cfs_periods_total{namespace="polls"}[30s])), 1)')"
  echo "$row" >> "$CSV"
  sleep $(( INTERVAL - ( $(date +%s) - t0 ) > 0 ? INTERVAL - ( $(date +%s) - t0 ) : 0 ))
done
