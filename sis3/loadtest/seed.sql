-- bulk script: lift the role's 5 s statement_timeout for this session only
SET statement_timeout = 0;

-- SIS #3 Deterministic Seed Dataset:
--   50,000 polls, 100,000 options (2 per poll), 500,000 votes (skewed hot polls), 20,000 idempotency keys.
-- Idempotent: skips if >= 50,000 seed polls already exist.

DO $$
DECLARE
    existing_polls INT;
BEGIN
    SELECT count(*) INTO existing_polls FROM polls WHERE question LIKE 'Seed poll #%';
    IF existing_polls >= 50000 THEN
        RAISE NOTICE 'Already seeded (% polls), skipping.', existing_polls;
        RETURN;
    END IF;

    -- 1. 50,000 polls
    INSERT INTO polls (creator_id, question, created_at)
    SELECT ((g - 1) % 10000) + 1,
           'Seed poll #' || g || ': which option do you prefer?',
           now() - ((g % 30) || ' days')::interval
    FROM generate_series(1, 50000) AS g;

    -- 2. 100,000 options (2 per poll)
    INSERT INTO options (poll_id, text, position)
    SELECT p.poll_id, 'Option ' || k || ' of poll ' || p.poll_id, (k - 1)::smallint
    FROM polls p
    CROSS JOIN generate_series(1, 2) AS k
    WHERE p.question LIKE 'Seed poll #%';

    -- 3. 500,000 votes:
    --    a) 200,000 votes across 50 hot polls (4,000 votes each)
    --    b) 300,000 votes across the remaining 49,950 polls
    WITH poll_opts AS (
        SELECT p.poll_id,
               min(o.option_id) AS opt0,
               max(o.option_id) AS opt1,
               row_number() OVER (ORDER BY p.poll_id) AS rn
        FROM polls p
        JOIN options o ON o.poll_id = p.poll_id
        WHERE p.question LIKE 'Seed poll #%'
        GROUP BY p.poll_id
    )
    INSERT INTO votes (poll_id, user_id, option_id, created_at)
    SELECT po.poll_id,
           u AS user_id,
           CASE WHEN u % 3 = 0 THEN po.opt1 ELSE po.opt0 END,
           now() - (((po.rn + u) % 86400) || ' seconds')::interval
    FROM poll_opts po
    CROSS JOIN generate_series(1, 4000) AS u
    WHERE po.rn <= 50;

    WITH poll_opts AS (
        SELECT p.poll_id,
               min(o.option_id) AS opt0,
               max(o.option_id) AS opt1,
               row_number() OVER (ORDER BY p.poll_id) AS rn
        FROM polls p
        JOIN options o ON o.poll_id = p.poll_id
        WHERE p.question LIKE 'Seed poll #%'
        GROUP BY p.poll_id
    ),
    spread AS (
        SELECT 51 + ((g - 1) % 49950) AS target_rn,
               1 + ((g - 1) / 49950) AS user_id,
               g
        FROM generate_series(1, 300000) AS g
    )
    INSERT INTO votes (poll_id, user_id, option_id, created_at)
    SELECT po.poll_id,
           s.user_id,
           CASE WHEN s.g % 2 = 0 THEN po.opt1 ELSE po.opt0 END,
           now() - ((s.g % 604800) || ' seconds')::interval
    FROM spread s
    JOIN poll_opts po ON po.rn = s.target_rn;

    -- 4. 20,000 idempotency keys (half expired > 24h for cleanup benchmark)
    INSERT INTO idempotency_keys (user_id, key, request_hash, status_code, response, created_at)
    SELECT ((g - 1) % 10000) + 1,
           md5('seed-idem-' || g)::uuid,
           repeat('a', 64),
           201,
           '{"poll_id":1}'::jsonb,
           CASE WHEN g <= 10000 THEN now() - interval '48 hours' ELSE now() - interval '1 hour' END
    FROM generate_series(1, 20000) AS g
    ON CONFLICT DO NOTHING;
END $$;

VACUUM ANALYZE;
