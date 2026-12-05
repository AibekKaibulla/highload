#!/usr/bin/env bash
# Rebuild + reload + rolling-restart app images after a code change:
#   bash k8s/redeploy.sh                  all four services
#   bash k8s/redeploy.sh vote-service     just one
set -euo pipefail
cd "$(dirname "$0")/.."
MODULES=${*:-"gateway poll-service vote-service counter-service"}
for m in $MODULES; do
  docker build -q -t "polls/$m:sis4" --build-arg MODULE="$m" . >/dev/null
  kind load docker-image "polls/$m:sis4" --name "${CLUSTER:-polls}" >/dev/null
  # imagePullPolicy: Never + same tag -> a restart picks up the newly loaded image
  kubectl -n polls rollout restart "deploy/$m" >/dev/null
done
for m in $MODULES; do kubectl -n polls rollout status "deploy/$m" --timeout=300s; done
