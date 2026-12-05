-- bulk script: lift the role's 5 s statement_timeout for this session only
SET statement_timeout = 0;

-- SIS #3 Stage 1: Covering & composite indexes for hot queries
-- 1. Vote results cache-miss aggregation (Index Only Scan on votes)
CREATE INDEX IF NOT EXISTS votes_poll_option_idx
    ON votes (poll_id, option_id);

-- 2. Reconciler recent-polls lookup (covering index replaces plain created_at index)
CREATE INDEX IF NOT EXISTS votes_created_at_poll_idx
    ON votes (created_at) INCLUDE (poll_id);
DROP INDEX IF EXISTS votes_created_at_idx;

-- 3. Poll options loading in GetPoll / ListPolls (eliminates Sort + heap visits)
CREATE INDEX IF NOT EXISTS options_poll_pos_cov_idx
    ON options (poll_id, position) INCLUDE (option_id, text);

-- 4. Creator poll listing (Index Only Scan for creator_id + keyset pagination)
CREATE INDEX IF NOT EXISTS polls_creator_poll_cov_idx
    ON polls (creator_id, poll_id) INCLUDE (question, created_at);

-- 5. Hourly idempotency key TTL cleanup
CREATE INDEX IF NOT EXISTS idempotency_keys_created_at_idx
    ON idempotency_keys (created_at);

VACUUM ANALYZE;
