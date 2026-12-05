-- bulk script: lift the role's 5 s statement_timeout for this session only
SET statement_timeout = 0;

-- SIS #3 Stage 2: Convert votes to 16-way HASH(poll_id) partitioned table
-- Preserves PK(poll_id, user_id) and FK(poll_id, option_id) while enabling partition pruning.
BEGIN;

CREATE TABLE votes_part (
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
            'CREATE TABLE votes_p%s PARTITION OF votes_part FOR VALUES WITH (MODULUS 16, REMAINDER %s)',
            lpad(i::text, 2, '0'), i
        );
    END LOOP;
END $$;

INSERT INTO votes_part (poll_id, user_id, option_id, created_at)
SELECT poll_id, user_id, option_id, created_at FROM votes;

DROP TABLE votes;
ALTER TABLE votes_part RENAME TO votes;

CREATE INDEX votes_poll_option_idx ON votes (poll_id, option_id);
CREATE INDEX votes_created_at_poll_idx ON votes (created_at) INCLUDE (poll_id);

COMMIT;

VACUUM ANALYZE votes;
