-- SIS #3 Full Tuned Schema (applied on fresh docker compose up)
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Role-level safety timeouts (overridden per-transaction by DbTimeouts via SET LOCAL)
ALTER ROLE polls SET idle_in_transaction_session_timeout = '30s';
ALTER ROLE polls SET lock_timeout = '2s';
ALTER ROLE polls SET statement_timeout = '5s';

CREATE TABLE users (
    user_id    INT PRIMARY KEY,
    username   VARCHAR(50) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE polls (
    poll_id    INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    creator_id INT NOT NULL REFERENCES users (user_id),
    question   VARCHAR(300) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX polls_creator_poll_cov_idx
    ON polls (creator_id, poll_id) INCLUDE (question, created_at);

CREATE TABLE options (
    option_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    poll_id   INT NOT NULL REFERENCES polls (poll_id),
    text      VARCHAR(100) NOT NULL,
    position  SMALLINT NOT NULL,
    UNIQUE (poll_id, option_id)
);
CREATE INDEX options_poll_pos_cov_idx
    ON options (poll_id, position) INCLUDE (option_id, text);

CREATE TABLE votes (
    poll_id    INT NOT NULL,
    user_id    INT NOT NULL REFERENCES users (user_id),
    option_id  INT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (poll_id, user_id),
    FOREIGN KEY (poll_id, option_id) REFERENCES options (poll_id, option_id)
) PARTITION BY HASH (poll_id);

DO $$
BEGIN
    FOR i IN 0..15 LOOP
        EXECUTE format(
            'CREATE TABLE votes_p%s PARTITION OF votes FOR VALUES WITH (MODULUS 16, REMAINDER %s)',
            lpad(i::text, 2, '0'), i
        );
    END LOOP;
END $$;

CREATE INDEX votes_poll_option_idx ON votes (poll_id, option_id);
CREATE INDEX votes_created_at_poll_idx ON votes (created_at) INCLUDE (poll_id);

CREATE TABLE idempotency_keys (
    user_id      INT NOT NULL,
    key          UUID NOT NULL,
    request_hash CHAR(64) NOT NULL,
    status_code  SMALLINT,
    response     JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, key)
);
CREATE INDEX idempotency_keys_created_at_idx ON idempotency_keys (created_at);

-- SIS4: transactional outbox (Lecture 9). A VoteCast row commits in the same transaction as the
-- vote; OutboxRelay deletes rows only after Kafka acked them. event_id is assigned at write time,
-- so a re-sent event keeps its identity and counter-service can drop the duplicate.
-- It is a queue table (insert -> delete within ~50 ms), so dead tuples pile up fast: vacuum it
-- after every ~1,000 dead rows instead of after 20 % of the table (the default scale factor).
CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    event_id     UUID NOT NULL,
    aggregate_id TEXT NOT NULL,          -- Kafka key (poll_id)
    type         TEXT NOT NULL,
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
) WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000,
        autovacuum_vacuum_cost_delay = 0);

-- Seed 100,000 test users
INSERT INTO users (user_id, username)
SELECT g, 'user' || g FROM generate_series(1, 100000) AS g;
