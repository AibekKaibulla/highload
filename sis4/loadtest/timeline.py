"""Turns a k6 CSV (--out csv=...) plus collect.sh samples into a per-window timeline and a chart.

    python loadtest/timeline.py results/e4-step            # reads e4-step.csv.gz + e4-step-cluster.csv
Outputs results/<name>-timeline.csv and results/<name>.png (RPS, p50/p99, errors, replicas, CPU).
"""
import csv
import gzip
import os
import sys
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

WINDOW = int(os.environ.get("WINDOW", "10"))


def load_k6(path):
    opener = gzip.open if path.endswith(".gz") else open
    by_win = defaultdict(lambda: {"lat": [], "err": 0, "rej": 0, "n": 0})
    t_min = None
    with opener(path, "rt", newline="") as fh:
        for r in csv.DictReader(fh):
            if r["metric_name"] != "http_req_duration":
                continue
            t = int(r["timestamp"])
            t_min = t if t_min is None else min(t_min, t)
            w = by_win[t // WINDOW * WINDOW]
            w["lat"].append(float(r["metric_value"]))
            w["n"] += 1
            st = r.get("status", "")
            if st in ("429", "503"):
                w["rej"] += 1
            elif st.startswith("5") or st == "0":
                w["err"] += 1
    return by_win


def load_cluster(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as fh:
        return list(csv.DictReader(fh))


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return np.nan


def main(prefix):
    name = os.path.basename(prefix)
    k6 = load_k6(prefix + ".csv.gz" if os.path.exists(prefix + ".csv.gz") else prefix + ".csv")
    cl = load_cluster(prefix + "-cluster.csv")
    t0 = min(k6)
    rows = []
    for w in sorted(k6):
        d = k6[w]
        lat = np.array(d["lat"])
        rows.append({
            "t": w - t0, "rps": d["n"] / WINDOW,
            "p50": np.percentile(lat, 50), "p95": np.percentile(lat, 95), "p99": np.percentile(lat, 99),
            "err_pct": 100 * d["err"] / d["n"], "rejected_pct": 100 * d["rej"] / d["n"],
        })
    with open(prefix + "-timeline.csv", "w", newline="") as fh:
        wr = csv.DictWriter(fh, fieldnames=list(rows[0]))
        wr.writeheader()
        for r in rows:
            wr.writerow({k: round(v, 2) for k, v in r.items()})

    t = [r["t"] for r in rows]
    fig, ax = plt.subplots(4, 1, figsize=(11, 12), sharex=True)
    ax[0].plot(t, [r["rps"] for r in rows], label="achieved RPS")
    ax[0].set_ylabel("req/s"); ax[0].legend(loc="upper left"); ax[0].grid(alpha=.3)
    ax[1].plot(t, [r["p50"] for r in rows], label="p50")
    ax[1].plot(t, [r["p95"] for r in rows], label="p95")
    ax[1].plot(t, [r["p99"] for r in rows], label="p99")
    ax[1].axhline(100, color="red", ls="--", lw=1, label="SLO p99 100 ms")
    ax[1].set_ylabel("latency, ms"); ax[1].set_yscale("log"); ax[1].legend(loc="upper left"); ax[1].grid(alpha=.3)
    ax[2].plot(t, [r["err_pct"] for r in rows], label="errors (5xx/timeouts) %")
    ax[2].plot(t, [r["rejected_pct"] for r in rows], label="rejected (429/503) %")
    ax[2].set_ylabel("%"); ax[2].legend(loc="upper left"); ax[2].grid(alpha=.3)
    if cl:
        ct = [int(c["ts"]) - t0 for c in cl]
        for col, lab in [("gw_pods", "gateway"), ("poll_pods", "poll"), ("vote_pods", "vote"),
                         ("counter_pods", "counter")]:
            ax[3].step(ct, [num(c[col]) for c in cl], where="post", label=f"{lab} pods")
        ax3b = ax[3].twinx()
        ax3b.plot(ct, [num(c["node_cpu_m"]) / 1000 for c in cl], color="gray", ls=":", label="node CPU (cores)")
        ax3b.set_ylabel("node CPU, cores")
        ax3b.legend(loc="upper right")
    ax[3].set_ylabel("replicas"); ax[3].legend(loc="upper left"); ax[3].grid(alpha=.3)
    ax[3].set_xlabel("seconds since start")
    fig.suptitle(name)
    fig.tight_layout()
    fig.savefig(prefix + ".png", dpi=110)
    print(f"wrote {prefix}-timeline.csv and {prefix}.png ({len(rows)} windows)")


if __name__ == "__main__":
    main(sys.argv[1])
