#!/usr/bin/env bash
# Helpers for the SIS4 experiments on the kind cluster. Source it: . loadtest/k8s-lib.sh
NS=polls
k() { kubectl -n "$NS" "$@"; }

# Pod IPs of an app (every replica, not one behind a Service)
pod_ips() { k get pods -l "app=$1" --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.status.podIP}{"\n"}{end}'; }

# admin_all <app> <port> <path> <json>: PUT the same runtime setting into EVERY replica,
# so an experiment flips one variable cluster-wide.
admin_all() {
  local app=$1 port=$2 path=$3 body=$4 ip
  for ip in $(pod_ips "$app"); do
    k exec deploy/toolbox -- curl -s -m 5 -X PUT "http://$ip:$port$path" \
      -H 'Content-Type: application/json' -d "$body" >/dev/null || echo "admin_all: $ip failed" >&2
  done
}
admin_get() { local app=$1 port=$2 path=$3 ip; for ip in $(pod_ips "$app"); do
  echo "$ip $(k exec deploy/toolbox -- curl -s -m 5 "http://$ip:$port$path")"; done; }
admin_post() { k exec deploy/toolbox -- curl -s -m 10 -X POST "http://$(pod_ips "$1" | head -1):$2$3"; }

psql_q() { k exec postgres-0 -- psql -U polls -d polls -At -c "$1"; }
redis_cli() { k exec deploy/redis -- redis-cli "$@"; }
kafka_cli() { k exec deploy/kafka-tools -- sh -c "$1"; }
consumer_lag() { kafka_cli '/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --describe --group counter-service 2>/dev/null' | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}'; }

# prom_q <promql>: instant query against the in-cluster Prometheus (NodePort -> localhost:9090)
prom_q() { curl -s --get "http://localhost:9090/api/v1/query" --data-urlencode "query=$1" \
  | python -c "import sys,json; r=json.load(sys.stdin)['data']['result']; print(' '.join(x['value'][1] for x in r) if r else 'NaN')"; }

wait_ready() { local d; for d in "$@"; do k rollout status "deploy/$d" --timeout=300s >/dev/null; done; }

# Restore every runtime switch to the defaults (start of each experiment)
defaults() {
  admin_all gateway 8080 /admin/resilience '{"circuit_breaker":true,"bulkhead":true,"vote_bulkhead":64,"poll_bulkhead":32,"retry_budget":true,"retry_ratio":0.1,"rate_limit":true,"votes_per_second":5,"vote_burst":10,"stale_fallback":true,"max_inflight":400}'
  admin_all vote-service 8081 /admin/cache '{"mode":"l1","l1_ttl_ms":1000,"coalesce":true}'
  admin_all poll-service 8081 /admin/cache '{"mode":"l1","l1_ttl_ms":60000,"coalesce":true}'
  admin_all vote-service 8081 /admin/votes '{"counter_mode":"outbox","reconciler":true}'
  admin_all vote-service 8081 /admin/chaos '{"latency_ms":0,"latency_rate":0,"fail_rate":0,"fail_after_rate":0,"crash_at":null}'
  admin_all poll-service 8081 /admin/chaos '{"latency_ms":0,"latency_rate":0,"fail_rate":0,"fail_after_rate":0,"crash_at":null}'
  admin_all counter-service 8081 /admin/counter '{"dedupe":true,"crash_after_apply":false}'
}
