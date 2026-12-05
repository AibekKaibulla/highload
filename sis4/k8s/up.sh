#!/usr/bin/env bash
# From zero to a running cluster (re-runnable):   bash k8s/up.sh
#   SKIP_BUILD=1 bash k8s/up.sh     reuse the images already built
# Needs: Docker Desktop (>= 5 GB VM, see README), kind, kubectl.
set -euo pipefail
cd "$(dirname "$0")/.."
CLUSTER=${CLUSTER:-polls}
MODULES="gateway poll-service vote-service counter-service"
log() { echo "[$(date +%T)] $*"; }

# 1. images first: the Maven build needs ~1 GB that the running cluster would otherwise compete for
if [ "${SKIP_BUILD:-0}" != 1 ]; then
  for m in $MODULES; do
    log "docker build polls/$m:sis4"
    docker build -q -t "polls/$m:sis4" --build-arg MODULE="$m" . >/dev/null
  done
fi

# 2. cluster
if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  log "kind create cluster $CLUSTER"
  kind create cluster --name "$CLUSTER" --config k8s/kind-config.yaml --wait 180s
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null
for m in $MODULES; do
  log "kind load polls/$m:sis4"
  kind load docker-image "polls/$m:sis4" --name "$CLUSTER" >/dev/null
done

# 3. add-ons: metrics-server (HPA) and ingress-nginx
log "add-ons"
kubectl apply -k k8s/addons >/dev/null

# 4. data layer
log "namespace, config maps, infra"
kubectl apply -f k8s/namespace.yaml >/dev/null
kubectl -n polls create configmap db-init --from-file=init.sql=db/init.sql --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n polls create configmap db-seed --from-file=seed.sql=loadtest/seed.sql --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl apply -k k8s/infra >/dev/null
kubectl -n polls rollout status statefulset/postgres --timeout=300s
kubectl -n polls rollout status statefulset/kafka --timeout=300s

# Jobs are immutable: create once
for j in kafka-topics db-seed; do
  kubectl -n polls get job "$j" >/dev/null 2>&1 || kubectl apply -f "k8s/jobs/$j.yaml" >/dev/null
done
log "waiting for topic creation and the seed (50k polls, 500k votes: ~1-3 min)"
kubectl -n polls wait --for=condition=complete job/kafka-topics --timeout=300s
kubectl -n polls wait --for=condition=complete job/db-seed --timeout=900s

# 5. monitoring + apps (the ingress webhook must be up before the Ingress object is created)
kubectl -n ingress-nginx wait --for=condition=ready pod -l app.kubernetes.io/component=controller --timeout=300s
kubectl apply -f k8s/monitoring/prometheus.yaml >/dev/null
kubectl apply -k k8s/apps >/dev/null
for d in poll-service vote-service counter-service gateway; do
  kubectl -n polls rollout status "deploy/$d" --timeout=300s
done

log "smoke test through the ingress"
for i in $(seq 1 20); do
  code=$(curl -s -o /dev/null -w '%{http_code}' http://localhost:8080/v1/polls/1 || true)
  [ "$code" = 200 ] && break
  sleep 2
done
echo "GET /v1/polls/1 -> $code"
kubectl -n polls get pods,hpa
log "ready: API http://localhost:8080/v1/polls   Prometheus http://localhost:9090"
