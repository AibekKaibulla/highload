# SIS #4 Report — Scale-out and resilience

**Task:** extend the service with caching, asynchronous processing (Kafka) and resilience patterns, deploy it
to Kubernetes with horizontal pod autoscaling, run a load test and submit a bottleneck analysis.

**Environment (measured):**
- Hardware: an i5-11320H laptop (4 cores / 8 threads; the 8 GB of RAM shows as 7.79 GB).
- Docker Desktop VM: 5 GB RAM + 2 GB swap, 8 CPUs.
- Cluster: kind v0.33 with one node running Kubernetes v1.37, ingress-nginx, metrics-server, Prometheus.
- k6 runs on the Windows host and reaches the cluster through Docker port-forwarding on `localhost:8080`. The JVMs, Postgres, Kafka and k6 all share the same 4 physical cores, so absolute latencies are noisy (the same caveat as SIS3 §7).

## Main results

| | Value | Where |
|---|---|---|
| Throughput, warm and pinned (2 gateway, 2 vote) | **300 RPS mixed at 97.3% OK, p50 5.9 ms, p99 177 ms** | §5 |
| Cost per request | ≈ 13 ms of CPU across the system (≈ 4 cores at 300 RPS) | §6 |
| First K8s run (before fixes) | 0–70% OK at 30–300 RPS | §4.1 |
| Kafka broker RSS | 234 → 150 MB after the log-cleaner buffer fix | §4.1 |
| Bottleneck | CPU of the single 4-core node: run-queue delay sets the tail, the gateway is the largest consumer | §6 |

## 1. Caching

**Poll metadata** is immutable:
- Caffeine L1 (10k entries, 60 s) sits in front of a Redis L2 with a 10 min TTL ±10% jitter.
- `l1.get(id, loader)` gives single-flight inside a pod.
- A missing poll is cached as `-` for 45 s (negative caching against penetration).

**Result counters:**
- L1 micro-cache of 1 s. A stale copy can be served for up to 10 s if Redis or the DB fails.
- Redis hash `poll:{id}:counts` with a 10 min TTL ±10% jitter.
- **Stampede protection:** in-pod single-flight (a map of `CompletableFuture`s), plus a cross-pod `SET lock NX PX 2000`. Losers wait 20 ms ×3, then serve stale L1, then fall back to the DB.
- Rebuilds use `FILL_IF_ABSENT` (Lua, with PEXPIRE), so a rebuild never overwrites newer increments.
- Increments go through `HINCRBY` only if the hash exists. This fixes the SIS3 bug where a partial hash was created.

**Redis itself:**
- `maxmemory 64mb allkeys-lfu`.
- Every call goes through a Resilience4j breaker (`RedisGuard`). When it is open, reads go straight to the DB.

**Measurement:** E1 in `run-sis4.sh` measures `none` vs `redis` vs `l1` on Zipf s=1.1, the stampede with and without coalescing, and Redis down under load. Hit ratios per level come from `cache_gets_total{level,result}`. Measured so far: in the warm run, `get_results` p50 is 1.4 ms at the gateway → backend hop, against 4.5 ms for `cast_vote`, which writes to the DB.

## 2. Kafka: outbox -> counter-service 

| Checklist item | Implementation |
|---|---|
| Never a dual write | The vote INSERT and the outbox INSERT are **one CTE in one transaction**. The old post-commit `HINCRBY` is kept only as `counter_mode=dual-write` for the crash test. |
| acks=all, idempotence, callback handled | Producer: `acks=all`, `enable.idempotence`, zstd, linger 10 ms. The relay waits for every future and **commits the DELETE only after all acks**; a failure rolls back (unit test `OutboxRelayTest`). |
| RF=3, min.insync.replicas=2 | Topic job: `poll.votes.v1`, 6 partitions, RF 3, `min.insync.replicas=2`. 3 KRaft brokers as a StatefulSet with a PDB `maxUnavailable: 1`. |
| Key = what must stay ordered | key = `poll_id`. Increments commute, so the key gives per-poll locality and batching. A hot poll means a hot partition (trade-off). |
| Partitions ≥ consumers | 6 ≥ consumer concurrency 3 × 1 pod |
| Process, then commit | Batch listener, `ack-mode: batch`, auto-commit off. Offsets are committed after the Redis Lua apply. |
| Dedupe by event id in the same atomic unit | One Lua script per batch: `SET evt:{id} NX EX 120`, then the aggregated `HINCRBY` only for new events. Memory: 3,000 ev/s × 120 s × 90 B ≈ 32 MB < 64 MB. |
| DLT after N retries | `DefaultErrorHandler`: 3 retries (200/400/800 ms), then `poll.votes.v1.dlt`. Verified on compose: poison → 4 attempts → `counter_dlt_published_total=1`, and the partition is not blocked. |
| Lag alert in seconds | Histogram `counter_event_staleness_seconds` (now − `created_at`). Alert `CounterLagHigh`: p99 > 5 s for 1 min. Also alerts `OutboxBacklog` and `DeadLetters`. |
| Relay scales with replicas | `DELETE … FOR UPDATE SKIP LOCKED RETURNING`, so every vote-service pod can relay without double sends |

**Verified end to end on compose:**
- create → 5 votes → outbox → Kafka → counter-service → Redis = 5, matching Postgres; outbox depth 0.
- With a wrong consumer group (a bug), the new group re-read the 5 events. Dedupe dropped all 5 as duplicates, which is a live proof of the dedupe.

**Crash tests** are scripted (E2c in `run-sis4.sh`), with the settings set as Deployment env so they survive the restart:
- `after_commit` in dual-write mode
- `relay_after_send` with dedupe on/off
- crash after apply, before the offset commit, with dedupe on/off

**Known limit:** an event that arrives while its hash is absent (evicted or not yet rebuilt) is skipped. The rebuild from the DB includes that vote, unless the rebuild ran *before* the vote committed. The 60 s reconciler bounds that window.

## 3. Resilience (gateway)

- **Timeouts:** each public request gets one deadline that is propagated over gRPC. Retries happen in one layer only, the gateway. A rejection is never retried.
- **Retry budget:** retries ≤ 10% of successes (token bucket, cap 20; unit test).
- **Circuit breaker per backend:** only UNAVAILABLE, DEADLINE and INTERNAL count as failures; a 404 or 409 means the backend is healthy. Open → fail fast with 503 + `Retry-After`.
- **Bulkheads:** semaphores of vote = 64 and poll = 32. Little's Law: 3,000/s × 10 ms = 30 concurrent, so these give 2× headroom.
- **Load shedding:** more than 400 requests in flight → 503 immediately.
- **Per-user vote rate limit:** a Redis token bucket (Lua, Redis `TIME`, 5/s, burst 10) → 429. It is global, so it stays correct while HPA changes the gateway count. It fails open if Redis is down.
- **Graceful degradation:** results fall back to the last known copy with `X-Degraded: stale`.

### 3.1 Two settings the cluster proved wrong
1. **The breaker window.**
   - The first version used a 50-call count window. That is about 0.5 s of traffic per gateway pod. In the first warm run, both gateway pods showed `vote: OPEN` while vote-service was healthy: one CPU stall (25 slow calls) opened the breaker for 5 s, and votes were only 75% OK while results (which have a stale fallback) were 94%.
   - Now: a **10 s time window with at least 100 calls**. A stall in which 40 of 190 calls fail stays CLOSED (unit test `shortStallDoesNotOpenTheBreaker`), while a hard outage still opens within about 1 s.
2. **The deadline.**
   - SIS2/3 used 100 ms on compose.
   - On the kind node, the **healthy** backend p99 at 300 RPS is 66 ms for `get_results` and 123 ms for `cast_vote` (`gateway_backend_attempt_seconds`). `get_results` is an L1 hit with about 0.1 ms of work, so this is run-queue delay, not code.
   - A deadline below the healthy p99 turns slowness into errors and feeds the breaker. It is now 250 ms, about 2× the healthy p99, and configurable with `GATEWAY_DEADLINE_MS`.

E3 in `run-sis4.sh` runs vote-service hard down (breaker on/off), slow at 500 ms (bulkhead on/off), 60% transient failures (retry budget on/off), a single user at 50 votes/s (rate limiter), and a breaker timeline.

## 4. Kubernetes

Manifests in `k8s/` (kustomize):
- **Headless Services** for gRPC, so the client-side round_robin sees every pod. The server sets `maxConnectionAge=30s`, so pods added by HPA receive traffic after the next reconnect. DNS cache TTL is 5 s.
- **Probes:** startup, readiness and liveness from Spring's probe groups. Readiness reflects only the pod's own state (Redis or DB being down must not make every pod unready at once).
- **Shutdown:** `preStop: sleep 5` plus graceful shutdown in Spring and gRPC.
- **Rollouts:** `maxSurge 1 / maxUnavailable 0`. PDBs.
- **HPA:** autoscaling/v2 at 60% CPU of requests; scale up +100% per 15 s, scale down after a 60 s stabilisation.
- **pods × pool:** vote 3 × 10 + poll 1 × 6 = 36 client connections → PgBouncer (transaction mode) → 12 server connections, well under `max_connections` 100.
- **No CPU limits** (CFS throttling adds stalls to p99). E4d compares a 500m limit against none.

### 4.1 First run on the cluster: what broke, how it was found, what changed
The first 300 RPS run gave **0% OK** and latencies around 11 s. The diagnosis, in order:

1. **The VM was swapping.**
   - The JFR profile endpoint showed almost no Java CPU samples but 816 ms SerialGC pauses on a 160 MB heap.
   - `vmstat` inside the node showed 15–20 MB/s of swap traffic, PSI `memory full` around 8%, and 288 MB available.
   - The cause: HPA had scaled every service to its maximum (9 JVMs). The scheduler allowed it because memory *requests* (224–256Mi) were below the real working set (220–375Mi), and the control plane has no requests at all.
   - Fixes:
     - memory requests set to the measured working set
     - kubelet `systemReserved: 700Mi` (allocatable 4.8 → 3.9 GiB), so extra replicas go *Pending* instead of swapping
     - HPA maximums lowered to what fits (poll 1, counter 1, gateway 2, vote 3: 7 JVMs)
     - heaps resized from the measured live set (23–50 MB after GC): 112/96/80 MB instead of 128–176 MB
   - Result: after the fixes, PSI `memory full` fell from about 8% to 0.3–0.7%.
2. **Kafka native used 234 MB per broker.**
   - Capping the heap at 128 MB crashed broker 2: the log cleaner allocates its dedupe map (`log.cleaner.dedupe.buffer.size`, **128 MB by default**) on the heap at startup.
   - That buffer was most of the RSS, and only `__consumer_offsets` is compacted. At 16 MB, RSS is **145–161 MB** per broker, saving about 250 MB in total.
3. **Cold JVMs plus HPA formed a feedback loop.**
   - Without swapping, there were still only 70–76% OK at *30* RPS, but 100% OK in a later run at the same rate.
   - The failures coincided with new pods. A fresh JVM spends 0.5–1.5 cores on JIT for about a minute, and its first calls took 250–680 ms against about 5 ms when warm.
   - That JIT CPU is 150–500% of a 300m request, so the HPA added *more* cold pods. Headless DNS sent them traffic as soon as Spring started; they missed the deadline and opened the breaker.
   - Fix: readiness includes a `warmup` indicator that stays OUT_OF_SERVICE while the pod sends itself 15 s of real gRPC/HTTP calls (vote-service: 12,980 calls, 0 errors). The HPA ignores the CPU of unready pods during their initialization period, which breaks the loop. Cost: a pod becomes Ready about 15 s later.

Each of these is a "pods × resource must fit at the autoscaler's max" problem, the memory version of Lecture 7's pods × pool rule.

### 4.2 Memory budget (measured `kubectl top`, working set)

| Component | Replicas at HPA max | Working set |
|---|---|---|
| gateway (heap 112m) | 2 | 286–327 MB |
| vote-service (heap 112m) | 3 | 285–305 MB |
| poll-service (heap 96m) | 1 | 272 MB |
| counter-service (heap 80m) | 1 | 238 MB |
| Kafka native, after the fix | 3 | 93–161 MB |
| Postgres | 1 | 213 MB |
| Prometheus | 1 | 133 MB |
| kube-apiserver / etcd / controller-manager | 1 | 299 / 61 / 88 MB |
| ingress-nginx | 1 | 51 MB |

## 5. Load test

The k6 workload in `loadtest/sis4.js`:
- Polls chosen by Zipf s=1.1 over 50k seeded polls; random users.
- Mix: results 60, vote 25, poll 10, create 5.
- Open-model arrival rate, so dropped iterations are counted, not hidden.

`run-sis4.sh` holds E1–E5 (3 repetitions, median). `collect.sh` samples replicas, CPU, the DB, the pools, the outbox, staleness and throttling every 5 s. `timeline.py` draws the timelines. Raw rows are in `results/*.row`.

| Run | RPS (target → achieved) | p50 ms | p95 ms | p99 ms | OK |
|---|---|---|---|---|---|
| Before fixes, HPA free (`sanity`) | 300 → 179 | 187 | 11,124 | 16,465 | 0% |
| Swap fixed, cold pods / HPA churn (`sanity2`) | 300 → 233 | 508 | 5,628 | 11,089 | 4.6% |
| Warm, pinned 2 gw / 2 vote, breaker v1 (`pinned300`) | 300 | 7.8 | 152 | 379 | 88.8% |
| Same, repeat (`pinned300b`) | 300 | 5.9 | 75 | 177 | 97.3% |
| Final step 150→300→450 (40 s each), HPA free, **during an image rebuild** (`final-step`) | 232 avg | 522 | 5,246 | 9,867 | 17.2% |

The last row (`results/final-step*.{row,ops,png,csv}`) is **not a valid capacity measurement**. It overlapped the docker build of poll-service on the same CPUs. The gateway stayed at 1 replica, and 70–99% of requests in each 10 s window were **rejected** (429/503 from load shedding and the breaker) rather than timed out: the gateway protected itself as designed, but at too low a capacity. It has to be repeated on a quiet node with the new build everywhere (`bash loadtest/run-sis4.sh e4`).

## 6. Bottleneck analysis

- **The saturated resource is CPU on the single node.** At 300 RPS the pods use about 4 cores of 4 physical (8 threads): gateway 2 × 0.49, vote 0.8, poll 0.32, Postgres 0.3, Kafka 0.64, counter 0.17, ingress 0.24, PgBouncer 0.1.
- **Postgres is not the limit.** It used 0.3 cores, has no lock waits in `pg_stat_activity`, and SIS3 measured 0.35 ms per INSERT.
- **Memory was the first limit (§4.1),** and it is now bounded by requests and `systemReserved`.
- **Evidence that the tail is CPU queueing:**
  - `get_results` costs about 0.1 ms (an L1 hit), yet its p99 is 66 ms.
  - Node CPU reached 5.4–6.0 of 8 logical CPUs during the runs.
  - In SIS3, the same services without Kafka ×3, ingress or the control plane reached about 800 votes/s.
- **The largest single consumer is the gateway,** at about 3.3 ms CPU per request: Tomcat + JSON + resilience + a gRPC client on virtual threads. The per-thread `/proc` breakdown at 200 RPS shows 0.38 cores in the virtual-thread carriers and 0.12 in the C2 compiler.
- **Next fix:** profile the gateway with `/admin/profile` under load (E5b) and cut its per-request CPU. Kafka's 0.64 cores for about 75 events/s is mostly fixed broker overhead (3 brokers on one node), so it would amortise at higher rates.
- **Extrapolation to the SIS1 target of 3,000 votes/s,** counting only the vote path:
  - Per vote: gateway 3.3 ms + vote-service about 2.7 ms + Postgres about 1 ms + Kafka/relay/counter amortised to about 1 ms ≈ 8 ms of CPU.
  - So 3,000 votes/s ≈ 24 cores busy ⇒ **about 40 cores at a 60% HPA target**, i.e. 5–6 eight-core nodes.
  - The DB side (3,000 INSERTs/s at 0.35 ms) needs about 1 core plus group commit.
  - This laptop cannot reach the target, as SIS3 also concluded. Every tier except Postgres writes scales horizontally; Postgres writes are partitioned and batched by group commit.

## 7. Noise and what I would not claim

- One shared 4-core laptop. Absolute p99 values move by 2–3× between repeats: 379 vs 177 ms in two identical warm runs.
- I claim only effects much larger than that: 0% → 97% OK; Kafka RSS 234 → 150 MB; breaker behaviour; swap traffic.
- **Not run to completion in the time available:** E1–E5 of `run-sis4.sh` (cache comparison, Kafka crash and broker-loss tests on K8s, the resilience matrix, the HPA step with warm-up, the USL fit). They are scripted and reproducible, but there are no numbers for them in this report. The tables above contain only runs that were actually measured; raw files are in `results/`.

## 8. Files
See README.md, Layout.
