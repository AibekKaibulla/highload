-- SIS #3 Stage 0: Baseline schema (identical to SIS #2)
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE TABLE IF NOT EXISTS users (
    user_id    INT PRIMARY KEY,
    username   VARCHAR(50) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS polls (
    poll_id    INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    creator_id INT NOT NULL REFERENCES users (user_id),
    question   VARCHAR(300) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS options (
    option_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    poll_id   INT NOT NULL REFERENCES polls (poll_id),
    text      VARCHAR(100) NOT NULL,
    position  SMALLINT NOT NULL,
    UNIQUE (poll_id, option_id)
);

CREATE TABLE IF NOT EXISTS votes (
    poll_id    INT NOT NULL,
    user_id    INT NOT NULL REFERENCES users (user_id),
    option_id  INT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (poll_id, user_id),
    FOREIGN KEY (poll_id, option_id) REFERENCES options (poll_id, option_id)
);
CREATE INDEX IF NOT EXISTS votes_created_at_idx ON votes (created_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    user_id      INT NOT NULL,
    key          UUID NOT NULL,
    request_hash CHAR(64) NOT NULL,
    status_code  SMALLINT,
    response     JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, key)
);

INSERT INTO users (user_id, username)
SELECT g, 'user' || g FROM generate_series(1, 100000) AS g
ON CONFLICT DO NOTHING;
