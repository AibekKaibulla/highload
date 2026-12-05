#!/usr/bin/env bash
# Delete the whole cluster (all data included).
set -euo pipefail
kind delete cluster --name "${CLUSTER:-polls}"
