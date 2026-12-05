#!/usr/bin/env bash
# Writes loadtest/data/polls.json = [[poll_id, option_a, option_b], ...] for the k6 SharedArray
# (one copy shared by all VUs instead of 50k polls copied into every VU by setup()).
set -euo pipefail
cd "$(dirname "$0")"
. ./k8s-lib.sh
psql_q "SELECT json_agg(json_build_array(poll_id, a, b) ORDER BY poll_id) FROM (
          SELECT poll_id, min(option_id) a, max(option_id) b FROM options
          WHERE poll_id <= 50000 GROUP BY poll_id) t" > data/polls.json
python -c "import json;d=json.load(open('data/polls.json'));print(len(d),'polls exported, first',d[0])"
