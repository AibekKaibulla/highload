# SIS #4 — Scale-out and resilience (Polls & Voting)

Extends SIS #3 with caching (Caffeine L1 + Redis L2), asynchronous counters over Kafka (transactional
outbox), resilience patterns (Resilience4j), and a Kubernetes deployment (kind) with HPA, load tests and a
bottleneck analysis. Results and reasoning: [REPORT.md](REPORT.md).

```mermaid
flowchart LR
  k6[k6 on host] -->|:8080| ING[ingress-nginx]
  ING --> GW["gateway (HPA 1-2)<br/>rate limit · load shed · breaker · bulkhead · retry budget · stale fallback"]
  GW -->|gRPC, headless svc| PS["poll-service (1)<br/>Caffeine L1 → Redis L2"]
  GW -->|gRPC, headless svc| VS["vote-service (HPA 1-3)<br/>L1 → Redis counts · outbox relay"]
  PS --> PGB[PgBouncer] --> PG[(Postgres 16<br/>votes × 16 hash partitions)]
  VS --> PGB
  VS -->|"INSERT vote + outbox row<br/>(one transaction)"| PG
  VS -->|"relay: DELETE … SKIP LOCKED → send → commit"| K[("Kafka × 3 KRaft<br/>poll.votes.v1: 6 partitions, RF 3, min.isr 2")]
  K --> CS["counter-service (1)<br/>batch · Lua dedupe+HINCRBY · DLT"]
  CS --> R[(Redis 7<br/>64 MB allkeys-lfu)]
  PS --> R
  VS --> R
  GW --> R
  PROM[Prometheus] -.scrapes.-> GW & PS & VS & CS
```

## Run it

Needs Docker Desktop with **≥ 5 GB** for the VM (`~/.wslconfig`: `memory=5GB`, `processors=8`, `swap=2GB`),
[kind](https://kind.sigs.k8s.io/) ≥ 0.33, kubectl, k6, and Python 3 with matplotlib for charts.

```bash
bash k8s/up.sh                 
bash loadtest/export-polls.sh  
bash loadtest/run-sis4.sh e1   # caching   (e2 Kafka, e3 resilience, e4 HPA, e5 bottleneck, all)
bash k8s/redeploy.sh vote-service   # after a code change: rebuild, kind load, rolling restart
bash k8s/down.sh
```

- API: `http://localhost:8080/v1/...` (same as SIS 2/3). Prometheus: `http://localhost:9090`.
- Runtime switches (all experiments flip one at a time):
  - `PUT /admin/cache`, `/admin/votes`, `/admin/chaos`, `/admin/counter` on the services.
  - `PUT /admin/resilience`, `/admin/settings` on the gateway.
  - `GET /admin/profile?seconds=30` returns a JFR CPU/GC summary of a live pod.
- `docker compose up` is kept as a fast dev loop: single broker, no replica, not used for measurements.
- Unit tests: `docker run --rm -v "$PWD:/src" -v polls-m2:/root/.m2 -w /src maven:3.9-eclipse-temurin-21 mvn test` (13 tests).

## Layout

| Path | What |
|---|---|
| `counter-service/` | new Kafka consumer: batch apply with dedupe in one Lua script, retries → DLT |
| `vote-service/.../outbox/OutboxRelay.java` | transactional outbox relay (SKIP LOCKED, commit after acks) |
| `vote-service/.../ResultsCache.java`, `poll-service/.../PollLogic.java` | L1+L2 cache-aside, jitter, negative cache, single-flight + Redis lock |
| `gateway/.../resilience/` | breaker, bulkhead, retry budget, Redis token-bucket rate limiter, load shedding |
| `api/.../diag/Warmup.java` | JIT warm-up gating readiness (found during the first K8s run, REPORT §4) |
| `k8s/` | kind config, add-ons, infra (Postgres, PgBouncer, Redis, Kafka), apps (Deployment+HPA+PDB), Prometheus |
| `loadtest/sis4.js`, `run-sis4.sh`, `collect.sh`, `timeline.py` | k6 Zipf workload, experiments E1–E5, cluster sampler, charts |
| `results/` | raw k6 rows/JSON, logs, charts |

