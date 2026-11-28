# SIS #3 Database tuning: measurements and decisions

**Task:** design the schema and indexes for the workload, analyse query plans with EXPLAIN ANALYZE, apply
partitioning, read replicas and connection pooling; before/after benchmark with p95/p99 and an explanation of every gain.

**Method: one change per stage**, same data and same load in every stage (`bash loadtest/run-sis3.sh`):

| Stage | Change | DB connection |
|---|---|---|
| S0 | SIS #2 schema (baseline) | direct to primary |
| S1 | + 5 indexes ([01-indexes.sql](db/migrations/01-indexes.sql)) | direct |
| S2 | + `votes` partitioned `HASH (poll_id)` × 16 ([02-partitioning.sql](db/migrations/02-partitioning.sql)) | direct |
| S3 | + read-only transactions routed to an async streaming replica | direct to both |
| S4 | + PgBouncer 1.23, transaction mode | PgBouncer |

**Data:** 100k users, 50k polls, 100k options, 500k votes. Polls 1–50 are "hot" with 4,000 votes each, and the other
300k votes are spread over the remaining polls ([seed.sql](loadtest/seed.sql)). `VACUUM ANALYZE` runs after seeding.

**Load:** k6, constant arrival rate, 30 s per run, calling poll-/vote-service REST directly with `X-Bypass-Cache: true`,
so every read reaches PostgreSQL (in production Redis answers most of them, see SIS #2).

| Workload | What it does | Rate |
|---|---|---|
| `results` | GetResults of a hot poll: count 4,000 votes | 500/s |
| `creator` | list the polls of a random creator | 500/s |
| `list` | a page of 100 polls with their options | 500/s |
| `vote` | CastVote, random poll × random user: always a new row | 600/s |
| `mixed` | 30 % vote, 40 % results, 20 % creator, 10 % list | 600/s |

**Environment:** laptop with 8 vCPU; Docker Desktop VM with 4 GB RAM; PostgreSQL 16 (primary 768 MB, replica 512 MB,
`shared_buffers=128MB`, `random_page_cost=1.1`); services `-Xmx320m`, Hikari pool 10. k6, the JVMs and both databases
share the same CPU, so latency is noisy (§7). Raw outputs: `results/run2/` (main run) and `results/run1/` (earlier repeat).

## Main results

**p99 in ms (success rate if below 100 %).** Run 2, after the `count(v.option_id)` fix from §2:

| Workload | S0 baseline | S1 + indexes | S2 + partitions | S3 + replica | S4 + PgBouncer |
|---|---|---|---|---|---|
| results (hot poll) | 66.0 | **14.5** | 40.0 | 22.7 | 99.2 * |
| creator | 616.3 (**53 %**) | **28.4** | 25.6 | 34.8 | 528.3 * (99.2 %) |
| list | 37.4 | 32.9 | 61.8 | 187.5 * | 191.8 * |
| vote | 34.1 | 54.3 | 59.5 | 1555.9 * (58 %) | 176.9 * |
| mixed | 191.9 | **78.4** | 300.7 | 624.0 * (92 %) | **65.5** |

\* runs right after a service restart, or during a VM stall (§7). Repeat in run 1 (same stages, `count(v.user_id)` version), p99 ms:
results 342.7 → 50.4 → 25.6 → 47.3 → 27.9; creator 583.6 (71 %) → 21.2 → 19.4 → 75.0 → 40.7.

**Time inside PostgreSQL** (`pg_stat_statements`, mean per call; this does not depend on laptop noise):

| Query | S0 | S1 | S2 | Why |
|---|---|---|---|---|
| GetResults, hot poll | 4.47 ms, 1,294 buffers | **0.58 ms, 14 buffers** | 1.73 ms | §2 index-only scan; §3 planning cost |
| ListPollsByCreator (polls part) | 3.6 ms, Seq Scan of 50k rows | **0.33 ms**, 4 buffers | 0.29 ms | §2 |
| CastVote INSERT | 0.38 ms, 21 buffers | 0.35 ms, 24 buffers | 0.53 ms, 31 buffers | write cost of the indexes (§2), partition routing (§3) |
| Idempotency cleanup (10k rows) | 9.6 ms, Seq Scan | **0.56 ms**, Index Scan | 0.54 ms | §2 |
| Reconciler (polls voted in the last 120 s) | 37.7 ms | 33.2 ms | **221 ms** | no partition pruning (§3) |

**What stays from each stage:**

| Change | Keep it? | Measured gain or cost |
|---|---|---|
| Indexes (S1) | **yes** | biggest gain: hot results 4.5 → 0.6 ms in the DB, creator listing from 53 % failures to 100 % success |
| Partitioning (S2) | yes, for growth | **no latency gain at 500k rows**; planning and insert cost more; the gain is per-partition vacuum and index size later (§3) |
| Read replica (S3) | yes, with lag guard + RYW | read queries moved off the primary (22k results queries ran on the replica); stale reads measured and fixed (§4) |
| PgBouncer (S4) | **yes** | primary backends: 117 → 13 at the same app pool size (§5) |
| Sync replication | no (async) | +0.9 ms p50 per commit for RPO = 0 (§4.3) |

---

## 1. Which wall are we at?

three walls: reads, size and writes, connections.

- **Reads:** 70 % of the mixed load is reads, and on a cache miss the two hot reads were the slowest queries
  (S0: results 4.5 ms with 1,294 buffers, creator listing a Seq Scan). **Wall #1, fixed by indexes (§2), then offloaded by the replica (§4).**
- **Writes:** one vote = 1 INSERT = 0.35 ms in the DB, plus a WAL fsync of ~1.1 ms (`pg_stat_wal`: about 21k fsyncs
  per 23k votes, 1.08 ms each). 3,000 votes/s × ~1.5 ms ≈ 4.5 busy connections, so one primary is not at the write wall.
  A replica does not help writes: it replays every one of them.
- **Connections:** 2 services × (primary pool + replica pool) is small today, but with autoscaling (`pods × pool`)
  it reaches `max_connections`. **Wall #3, handled by PgBouncer (§5).**

## 2. Indexes and query plans (S0 -> S1)

All plans: `results/run2/explain-s0.txt`, `explain-s1.txt` (`EXPLAIN (ANALYZE, BUFFERS)`, same queries as the Java code;
the script runs inside `BEGIN … ROLLBACK`).

| Index | Query (code) | Plan before → after | Before → after |
|---|---|---|---|
| `votes (poll_id, option_id)` | GetResults count, `VoteLogic.results` | Index Scan on `votes_pkey` + 4,000 heap visits → **Index Only Scan, Heap Fetches 0** | 8.6 ms, 1,294 buffers → **1.2 ms, 14 buffers** |
| `polls (creator_id, poll_id) INCLUDE (question, created_at)` | ListPollsByCreator, `PollLogic.list` | **Seq Scan**, 49,995 rows removed + Sort → Index Only Scan, already sorted | 3.6 ms, 569 buffers → 0.33 ms, 4 buffers |
| `options (poll_id, position) INCLUDE (option_id, text)` | options of a page of polls, `loadPolls` | Index Scan + heap → Index Only Scan, no Sort | 500 → 303 buffers |
| `idempotency_keys (created_at)` | hourly cleanup | Seq Scan → Index Scan | 9.6 → 0.56 ms |
| `votes (created_at) INCLUDE (poll_id)` replaces `votes (created_at)` | reconciler | Index Scan → Index Only Scan, but **Heap Fetches = all rows** | 37.7 → 33.2 ms |

**The EXPLAIN that changed the code.** In the first run, after adding `(poll_id, option_id)`, the plan still said
**Index Scan**, not Index Only Scan, at 2,561 buffers. The query was `count(v.user_id)`, and `user_id` is not in that index,
so Postgres visited the table for every one of the 4,000 rows. Changing it to `count(v.option_id)` gives the same answer
(it counts the joined rows, NULL when the poll has no votes) and makes the scan index-only: **2,561 → 14 buffers**.
I checked the plan instead of trusting the plan document's claim.

**The bug EXPLAIN found (N+1 style).** `loadPolls` read the options of a page with `poll_id BETWEEN min AND max`. That is
fine for a page of consecutive ids, but a creator's polls are 42, 10042, 20042, 30042, 40042, so the range read
**80,002 options to return 10** (Q3b: 36.7 ms, 80k buffers). It now uses `poll_id = ANY(ids)`: 0.13 ms, 19–28 buffers (Q3c).
Every list request is still exactly **2 queries** (polls, then all their options): no N+1.

**Why the reconciler's index barely helped:** it reads rows written in the last 2 minutes. Those pages are not yet marked
all-visible (VACUUM has not run on them), so an index-only scan still checks the heap: `Heap Fetches: 30505`. The
`INCLUDE (poll_id)` cost (17 MB, the largest index on `votes`) is not worth it for a query that runs once a minute.
**Next step:** go back to a plain `(created_at)` index, or drop it and track "recently voted polls" in a Redis set.

### The write bill

Each vote now updates 3 B-trees instead of 2 (PK, `(poll_id, option_id)`, `(created_at)`).

| | S0 | S1 |
|---|---|---|
| Buffers touched per INSERT | 21.1 | 24.2 (+15 %) |
| INSERT mean time in DB | 0.38 ms | 0.35 ms (no visible change; noise is larger than the cost) |
| Index size on `votes` (530k rows) | PK 15 MB + created_at 14 MB | PK 15 MB + poll_option 5.4 MB + created_at_poll 17 MB |
| Index scans during a stage (`pg_stat_user_indexes`) | | `votes_poll_option_idx` 50,509; `votes_created_at_poll_idx` **5** |

The `(poll_id, option_id)` index pays for itself: it is used 50k times per stage and cuts the hot read 7×. The `created_at`
index is maintained on every vote and used 5 times. That is the one to rethink (above). The other new indexes are on
tables that are written once per poll (`polls`, `options`) or once per poll creation (`idempotency_keys`), so their write
cost is negligible.

## 3. Partitioning (S1 -> S2)

`votes` is `PARTITION BY HASH (poll_id)` into 16 partitions. The primary key `(poll_id, user_id)` still enforces
one vote per user per poll, because it contains the partition key.

**Does the partition key prune?** Yes for the hot queries: CastVote and GetResults filter by `poll_id`, and the plan
reads one partition only (`Index Only Scan using votes_p08_poll_id_option_id_idx on votes_p08`, Q1 in `explain-s2.txt`).
**No for the reconciler:** its poll ids come from a subquery, so the planner cannot prune, and it hash-joins Seq Scans
of all 16 partitions: 33 → **221 ms**. It is a background job once a minute, so this is acceptable, but it is the
query that partitioning made worse.

**Why HASH (poll_id) and not monthly RANGE (created_at):**
- A unique key on a partitioned table must contain the partition key. Range by `created_at` would turn the PK into
  `(poll_id, user_id, created_at)`, and then the same user could vote again in another month. That breaks requirement #2.
- Every hot query filters by `poll_id`, never by time, so range partitions would not prune for them.
- Votes are never deleted (results stay visible), so "drop an old month" has no use here.
  The time-based table is `idempotency_keys` (24 h TTL), but range-partitioning it would also force `created_at` into
  its PK and break idempotency, so it keeps `DELETE … WHERE created_at < …` with the index (0.56 ms for 10k rows).

**Measured gain: none at 500k rows, and a small cost.** GetResults in the DB went 0.58 → 1.73 ms and INSERT
0.35 → 0.53 ms (31 instead of 24 buffers). The extra time is planning: with 16 partitions the planner must
check partition bounds (Q1 planning time 2.3 → 3.6 ms, more than the 1.3 ms execution). The whole `votes` table is
28 MB and fits in `shared_buffers`, so smaller per-partition B-trees save nothing yet.

**Why keep it:** at the target of 100k active polls with millions of votes, each partition is 1/16 of the table, so
autovacuum works per partition (short, frequent runs; the visibility map stays fresh, which is what index-only scans need)
and each partition's indexes stay small. It also prepares sharding by `poll_id` later: the same key, moved across nodes.
At today's size the honest result is "not yet worth it". I would enable it when the table no longer fits in memory.

One more effect seen in run 1: the seed inserted the 50 hot polls interleaved, so poll 1's votes were spread over
~1,300 heap pages. After the rebuild into partitions they were 16× denser (2,561 → 263 buffers). That gain came from
physical locality, not from pruning, and the index-only scan removes the heap visits anyway.

## 4. Read replica, lag and read-your-writes (S2 → S3)

The primary streams WAL to a hot standby (`pg_basebackup -R`, physical slot `replica_1_slot`):
`pg_stat_replication` shows `walreceiver | streaming | async`.

**Which reads tolerate lag** (listed explicitly; everything else uses the primary):

| Read | Replica? | Why |
|---|---|---|
| GetResults on a cache miss | yes | a count a moment old is fine; protected by RYW for 3 s after a vote |
| GetPoll on a cache miss, ListPolls, ListPollsByCreator | yes | polls do not change after creation; RYW covers "I just created it" |
| CastVote, CreatePoll, idempotency lookup | **no** | writes, and the idempotency check must see the latest row |
| CounterReconciler | **no** | it rewrites Redis counters; a stale count would overwrite a fresh one |

How it works: `@Transactional(readOnly = true)` style `TransactionTemplate` + `DbRoutingDataSource`
(`AbstractRoutingDataSource`) behind `LazyConnectionDataSourceProxy`, so the connection is chosen at the first SQL
statement, after the transaction is marked read-only. **Proof that it ran:** in S3, `pg_stat_statements` on the
replica shows 22,141 GetResults and 35,268 options queries, and the primary shows only votes.

### 4.1 Is lag monitored and acted on? (stale-read test, `results/run2/lag-test.md`)

WAL replay on the replica is paused (`pg_wal_replay_pause()`), then a poll is created and read back immediately:

| Case | Routing settings | Result |
|---|---|---|
| A. replica, no protection | lag guard off, RYW off | **HTTP 404: stale read**, the new poll is not on the replica |
| B. read-your-writes | RYW on (3 s window) | HTTP 200: the poll was written < 3 s ago, so the read goes to the primary |
| C. lag guard | max lag 500 ms, RYW off | HTTP 200: measured lag 3,736 ms > 500, the replica is taken out of rotation |
| D. replay resumed | defaults | HTTP 200 from the replica |

- **Lag guard** (`ReplicaLagMonitor`): every second it asks the replica
  `now() - pg_last_xact_replay_timestamp()` (0 when replay has caught up). Above `max-lag-ms` (500), or if the probe fails,
  all reads go to the primary until it recovers. Exported as `db_replica_lag_ms` and `db_replica_healthy` for alerts.
- **Read-your-writes** (`ReadYourWritesTracker`): a write sets `ryw:poll:{id}` / `ryw:creator:{id}` in Redis for 3 s
  (local map as fallback), and reads of that key go to the primary. The scope is **per poll**, not per user: after any vote
  on poll P, everyone's results read of P goes to the primary for 3 s. That is stronger (nobody sees counts go backwards)
  but keeps polls under constant voting on the primary. That is acceptable because Redis serves those reads first.

### 4.2 Did the replica make reads faster here?

Not measurably in latency: the replica runs on the same laptop CPU, so moving a query there does not add CPU.
What it shows is the mechanism: read load leaves the primary, which on real hardware (separate machines) is the
capacity gain for a 70 %-read workload.

### 4.3 RPO and RTO, matched by the commit mode

Sync replication = `synchronous_standby_names='*'` (commit waits until the replica has flushed the WAL), set at runtime.
Vote at 600/s:

| Commit mode | p50 | p95 | p99 (run 2) | p99 (run 1, 800/s) |
|---|---|---|---|---|
| async (chosen) | 6.0 ms | 36.7 | 91.0 | 168.5 |
| sync | 6.9 ms | 30.8 | 69.2 | 530.9 |

The p50 shows the steady cost: **+0.9 ms per commit**, one extra network round trip and fsync on the replica.
The tail flips between runs (laptop noise), so p99 does not settle it here.

| | Async (chosen) | Sync |
|---|---|---|
| **RPO** (data lost when the primary dies) | votes from the last replication lag: normally < 1 s (lag guard alarm at 500 ms) | 0 |
| **RTO** (time to accept writes again) | manual `pg_promote()` on the replica + repoint PgBouncer: ~1–5 min | same, **plus** writes block if the only sync replica is down |

Losing up to a second of votes in a primary crash is acceptable for polls (users can vote again; nothing financial).
Making every vote wait for a second server, and stop when that server is down, is not.

## 5. Connection pooling (S3 -> S4, and the pool sweep)

**Pool size by Little's Law:** connections = throughput × time a connection is held. A vote holds it for
BEGIN + SET LOCAL + INSERT + COMMIT ≈ 1.5–3 ms (0.35 ms of SQL, the rest is round trips and the 1.1 ms WAL fsync).
3,000 votes/s × 3 ms ≈ **9 connections**, which matches the lecture's ceiling of `cores × 2 + spindles` ≈ 9–10 for 4 cores.
So vote-service uses pool 10, and PgBouncer has `default_pool_size = 12` (+4 reserve) per database.

**Do pods × pool fit?** `max_connections = 200`. Per pod: vote-service 10 primary + 10 replica, poll-service 6 + 8.
Without PgBouncer the primary gets `vote pods × 10 + poll pods × 6`: at an autoscaler maximum of 10 + 10 pods that is
160 backends, and at 15 + 15 it is 240 > 200, so new pods fail to connect. With PgBouncer the primary always gets **≤ 16**.

**Pool sweep** (vote at 800/s, Hikari pool of vote-service = 5 / 20 / 100; `results/run2/summary.md`):

| Pool | Direct: p99 | Direct: wait for a connection | Direct: primary backends | PgBouncer: p99 | PgBouncer: wait | PgBouncer: backends |
|---|---|---|---|---|---|---|
| 5 | 1,610 ms (69 %) | 406 ms | 22 | 1,391 ms (67 %) | 434 ms | 11 |
| 20 | 789 ms (97 %) | 127 ms | 37 | 821 ms (91 %) | 265 ms | 13 |
| 100 | 984 ms (99.8 %) | 32 ms | **117** | 952 ms (96 %) | 170 ms | **13** |

800 votes/s right after a service restart is above what this laptop sustains, so all rows are overloaded. Read them
for the trend, not the absolute p99:
- **Pool 5 is too small:** 400 ms average wait just to get a connection, a third of requests fail.
  Hikari's `connection-timeout: 500` makes them fail fast instead of queueing forever, as the lecture asks.
- **Pool 100 direct "works" by opening 117 backends.** Each backend is a Postgres process (~5–10 MB); this is exactly
  the connection wall. The wait goes down only because the queue moved into Postgres.
- **With PgBouncer, backends stay at 11–13 whatever the app asks for.** The app's pool of 100 now waits inside
  PgBouncer (170 ms) because only 12 server connections exist. **PgBouncer does not add capacity, it caps backends**;
  the queue moves to where it is cheap.

**PgBouncer in transaction mode, what breaks:** session state. The services only use `SET LOCAL statement_timeout`
(transaction-scoped, safe), no session `SET`, advisory locks, `LISTEN` or temp tables. The JDBC driver's server-side prepared
statements work because PgBouncer ≥ 1.21 has `max_prepared_statements = 200`. The role-level timeouts
(`statement_timeout 5s`, `lock_timeout 2s`, `idle_in_transaction_session_timeout 30s`) apply to every server connection.

## 6. Review checklist

| Check | Status |
|---|---|
| Every hot query has a plan | 6 queries in `explain.sql`, before/after per stage in `results/run2/explain-s*.txt` |
| Indexes match access patterns | equality first (`poll_id`, `creator_id`), then range/sort (`poll_id >`, `position`); the one weak index is called out (§2) |
| Queries per request are counted | list = 2 queries for any page size; vote = 1 INSERT (+1 SELECT only on a duplicate) |
| Read-modify-write is protected | no read-then-write: `INSERT … ON CONFLICT DO NOTHING RETURNING`; counters via atomic `HINCRBY` |
| Transactions are short | no network calls inside: Redis `HINCRBY` runs after COMMIT; `SET LOCAL statement_timeout` = remaining deadline |
| 40001 and 40P01 are retried | mapped to `UNAVAILABLE` (retryable) in `DbErrors`, and the gateway retries the whole call with backoff (SIS #2); `25006` (write sent to a replica) too |

## 7. Noise and what I would not claim

- k6, 3 JVMs, 2 Postgres and Redis share 8 vCPU. During S3 "vote", **WAL fsync took 6.8 ms instead of ~1.1 ms**
  (`pg_stat_wal`), and Redis commands timed out at 50 ms in the same minute. The whole VM stalled, so the 58 % row is
  not caused by the replica (S3 changes only reads).
- Runs right after a service restart (S2, S3, S4, every pool point) include the JVM warm-up seen in SIS #2.
- Therefore the claims in this report are based on **time and buffers inside Postgres** (`pg_stat_statements`, EXPLAIN),
  which are stable, and the p99 tables are used for the large effects only (S0 → S1: 53 % → 100 % success, p99 616 → 28 ms).
- The target of 3,000 votes/s was not reached on this laptop (it saturates at ~800 votes/s with everything running).
  The DB side is not the limit: 0.35 ms per INSERT and ~2 commits per fsync.
- `run-sis3.sh` now repeats every measurement 3 times and reports the median p99 with the min–max range
  (`REPS=3`); the tables above come from the earlier single-run version. I also tried running k6 inside the Docker
  network to avoid Windows port forwarding: 3 × 15 s of votes at 600/s gave p99 543 / 158 / 139 ms vs 94 / 64 ms with k6
  on the host, because k6 then takes CPU from the same VM. So k6 stays on the host (`K6=docker` is still an option).

## 8. Files

| File | What |
|---|---|
| `db/init.sql` | final tuned schema |
| `db/migrations/00-base.sql`, `01-indexes.sql`, `02-partitioning.sql` | the stages |
| `loadtest/run-sis3.sh` | runs everything; `explain.sql`, `bench-db.js`, `seed.sql` |
| `service-common/.../db/` | `DbRoutingDataSource`, `ReplicaLagMonitor`, `ReadYourWritesTracker`, `DbAdminController` |
| `results/run2/` | main run: `summary.md`, `explain-s*.txt`, `statements-s*.txt`, `indexes-s*.txt`, `lag-test.md` |
| `results/run1/` | first run (before the `count(v.option_id)` fix, 800/s for vote and mixed) |
