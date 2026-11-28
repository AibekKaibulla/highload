-- SIS #3: EXPLAIN (ANALYZE, BUFFERS) of the hot queries, exactly as the services send them.
-- Runs inside a transaction that is rolled back, so the INSERT/DELETE leave nothing behind.
--   docker compose exec -T postgres-primary psql -U polls -d polls < loadtest/explain.sql
\pset pager off
BEGIN;

\echo '=== Q1 GetResults on a hot poll (4,000 votes), VoteLogic.results cache miss ==='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT o.option_id, count(v.option_id) FROM options o
LEFT JOIN votes v ON v.poll_id = o.poll_id AND v.option_id = o.option_id
WHERE o.poll_id = 1 GROUP BY o.option_id ORDER BY o.option_id;

\echo '=== Q2 CastVote, VoteLogic.cast ==='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
INSERT INTO votes (poll_id, user_id, option_id)
VALUES (777, 99999, (SELECT min(option_id) FROM options WHERE poll_id = 777))
ON CONFLICT (poll_id, user_id) DO NOTHING RETURNING option_id;

\echo '=== Q3a ListPollsByCreator, polls part (creator 42) ==='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT poll_id, creator_id, question, (extract(epoch FROM created_at) * 1000)::bigint
FROM polls WHERE creator_id = 42 AND poll_id > 0 ORDER BY poll_id LIMIT 50;

\echo '=== Q3b options for those polls, OLD code: poll_id BETWEEN min AND max ==='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT poll_id, option_id, text FROM options WHERE poll_id BETWEEN 42 AND 40042 ORDER BY poll_id, position;

\echo '=== Q3c options for those polls, NEW code: poll_id = ANY(ids) ==='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT poll_id, option_id, text FROM options
WHERE poll_id = ANY('{42,10042,20042,30042,40042}'::int[]) ORDER BY poll_id, position;

\echo '=== Q4 ListPolls page (100 polls) + their options ==='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT poll_id, creator_id, question FROM polls WHERE poll_id > 25000 ORDER BY poll_id LIMIT 100;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT poll_id, option_id, text FROM options
WHERE poll_id = ANY(ARRAY(SELECT generate_series(25001, 25100))) ORDER BY poll_id, position;

\echo '=== Q5 CounterReconciler (polls with votes in the last 120 s) ==='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT poll_id, option_id, count(*) FROM votes
WHERE poll_id IN (SELECT DISTINCT poll_id FROM votes WHERE created_at > now() - interval '120 seconds')
GROUP BY poll_id, option_id;

\echo '=== Q6 idempotency key cleanup (hourly) ==='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
DELETE FROM idempotency_keys WHERE created_at < now() - interval '24 hours';

ROLLBACK;

\echo '=== Table and index sizes ==='
SELECT c.relname, pg_size_pretty(pg_relation_size(c.oid)) AS size
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relkind IN ('r', 'i') AND c.relname NOT LIKE 'votes\_p%'
ORDER BY pg_relation_size(c.oid) DESC;
