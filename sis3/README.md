# Polls & Voting — SIS #3: Database tuning

SIS #2 built the services (REST at the edge, gRPC inside, idempotency, deadlines, retries).
SIS #3 tunes the PostgreSQL layer under them: **indexes checked with EXPLAIN ANALYZE, a partitioned
`votes` table, a streaming read replica with lag-aware routing, and PgBouncer**, each measured
before/after with p50/p95/p99. Measurements and the explanation of every gain: **[REPORT.md](REPORT.md)**.

## Requirements

| Functional | Non-functional |
|---|---|
| Create a poll with 2–10 options | 3,000 vote writes/s at peak |
| Vote once per poll per user | 100k active polls (seeded: 50k polls, 100k options, 500k votes) |
| View results | p99 < 100 ms for vote and view |

## Architecture

![Architecture (SIS #2)](architecture.png)

What SIS #3 adds below the services:

```mermaid
flowchart LR
    GW[Gateway :8080] -->|gRPC| PS[poll-service]
    GW -->|gRPC| VS[vote-service]
    PS & VS --> R[(Redis<br/>cache + RYW marks)]
    PS & VS -->|writes, RYW reads,<br/>reconciler| BP[PgBouncer primary<br/>transaction mode, 12 backends]
    PS & VS -->|read-only tx,<br/>if lag &lt; 500 ms| BR[PgBouncer replica<br/>transaction mode, 12 backends]
    BP --> PP[(Postgres primary<br/>votes: 16 hash partitions)]
    BR --> PR[(Postgres hot standby)]
    PP -->|async WAL stream,<br/>slot replica_1_slot| PR
    PS & VS -.->|lag probe every 1 s| PR
```

## Data model

![Core entities](core_entities.png)

| Table | Key | Indexes added in SIS #3 (query they serve) |
|---|---|---|
| `polls` | `poll_id` | `(creator_id, poll_id) INCLUDE (question, created_at)`: list a creator's polls |
| `options` | `option_id`, `UNIQUE (poll_id, option_id)` | `(poll_id, position) INCLUDE (option_id, text)`: options of a poll, already sorted |
| `votes` | `PK (poll_id, user_id)`, **`PARTITION BY HASH (poll_id)` × 16** | `(poll_id, option_id)`: results count, index-only<br/>`(created_at) INCLUDE (poll_id)`: reconciler (replaces plain `created_at`) |
| `idempotency_keys` | `(user_id, key)` | `(created_at)`: hourly cleanup |

`votes` is partitioned by **hash of `poll_id`**, because every hot query filters by `poll_id`: casting a vote
and counting results touch 1 of 16 partitions. The primary key `(poll_id, user_id)` contains the partition key, so
"one vote per user per poll" is still enforced by the database. Why not monthly range partitions: [REPORT.md §3](REPORT.md#3-partitioning).

## How a read is routed

```mermaid
flowchart TD
    A[read: GetPoll / ListPolls / GetResults<br/>cache miss] --> B{this poll or creator<br/>written in the last 3 s?<br/>Redis ryw:* key}
    B -- yes --> P[(primary)]
    B -- no --> C{replica healthy and<br/>lag &le; 500 ms?}
    C -- no --> P
    C -- yes --> Q[(replica)]
    W[write: CreatePoll / CastVote<br/>reconciler] --> P
    W -.->|after commit| M[set ryw:poll:id, ryw:creator:id<br/>TTL 3 s]
```

- **Routing** (`service-common/.../db/`): `DbRoutingDataSource` (Spring `AbstractRoutingDataSource`) picks
  `primary` or `replica` per transaction. It sits behind `LazyConnectionDataSourceProxy`, so the connection is
  taken at the first SQL statement, when the transaction is already marked read-only.
- **Lag guard**: `ReplicaLagMonitor` asks the replica every second how far behind it is. Above 500 ms, or if the
  replica is unreachable, all reads go to the primary until it recovers. Metrics: `db_replica_lag_ms`,
  `db_replica_healthy`, `db_routing_calls_total{target,reason}`.
- **Read-your-writes**: after a write, `ReadYourWritesTracker` puts a 3-second mark in Redis, so the next read of
  that poll goes to the primary even if the replica has not replayed the write yet.

### Vote write (unchanged from SIS #2, now through PgBouncer into one partition)

```mermaid
sequenceDiagram
    participant VS as vote-service
    participant B as PgBouncer (tx mode)
    participant PG as Postgres primary
    participant R as Redis
    VS->>B: BEGIN, SET LOCAL statement_timeout
    B->>PG: takes a free backend for this transaction
    VS->>PG: INSERT INTO votes ... ON CONFLICT DO NOTHING RETURNING
    Note over PG: hash(poll_id) → votes_p07 only<br/>PK + 2 indexes updated
    VS->>PG: COMMIT
    B-->>B: backend goes back to the pool
    VS->>R: HINCRBY poll:{id}:counts (only if a row was inserted)
    VS->>R: SET ryw:poll:{id} EX 3s
```

## How to run

```bash
docker compose up --build -d                       # primary, replica, 2 PgBouncers, redis, services, gateway, monitoring
docker compose exec -T postgres-primary psql -U polls -d polls < loadtest/seed.sql   # 50k polls, 500k votes (~30 s)
docker compose exec postgres-primary psql -U polls -d polls -c "SELECT application_name, state, sync_state FROM pg_stat_replication"

# reads straight from Postgres (X-Bypass-Cache skips Redis):
curl -H "X-Bypass-Cache: true" localhost:8092/internal/polls/1/results
curl "localhost:8091/internal/polls?creator_id=42"

# routing switches at runtime (poll-service :8091, vote-service :8092):
curl localhost:8091/admin/db-routing
curl -X PUT localhost:8091/admin/db-routing -H "Content-Type: application/json" \
     -d '{"replica_enabled":true,"max_lag_ms":500,"ryw_enabled":true,"ryw_window_ms":3000}'

# all query plans:
docker compose exec -T postgres-primary psql -U polls -d polls < loadtest/explain.sql
```

**Full benchmark** (needs [k6](https://k6.io), ~75 min): `bash loadtest/run-sis3.sh` runs, one change at a time:

| Step | What changes | Connection |
|---|---|---|
| `s0` | SIS #2 schema, fresh seed (baseline) | direct to primary |
| `s1` | + indexes ([01-indexes.sql](db/migrations/01-indexes.sql)) | direct |
| `s2` | + hash partitioning ([02-partitioning.sql](db/migrations/02-partitioning.sql)) | direct |
| `s3` | + read-only transactions on the replica | direct to both |
| `s4` | + PgBouncer in transaction mode | PgBouncer |
| `lag` | pause WAL replay, write, read: stale read, then fixed by RYW and by the lag guard | |
| `commit` | async vs synchronous replication commit latency | |
| `pool` | Hikari pool 5 / 20 / 100, direct vs PgBouncer, p99 and backend count | |

Each stage writes `results/explain-sN.txt` (EXPLAIN ANALYZE, BUFFERS), `statements-sN.txt` (pg_stat_statements),
`indexes-sN.txt` (pg_stat_user_indexes) and k6 rows. Everything is collected in `results/summary.md`.
A single run: `k6 run -e OP=results_miss -e RATE=600 loadtest/bench-db.js` (`OP=vote|results_miss|list|list_creator|mixed`).

| Path | What it is |
|---|---|
| [db/init.sql](db/init.sql) | final tuned schema (used by `docker compose up`) |
| [db/migrations/](db/migrations/) | `00-base` (SIS #2 schema), `01-indexes`, `02-partitioning`: one stage each |
| [db/primary/](db/primary/), [db/replica/](db/replica/) | replication user + slot; replica bootstrap with `pg_basebackup` |
| [service-common/.../db/](service-common/src/main/java/com/polls/common/db/) | routing data source, lag monitor, read-your-writes tracker, `/admin/db-routing` |
| [loadtest/](loadtest/) | `seed.sql`, `explain.sql`, `bench-db.js`, `run-sis3.sh` |

