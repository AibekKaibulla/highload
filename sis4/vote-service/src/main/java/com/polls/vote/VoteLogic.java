package com.polls.vote;

import com.polls.api.ApiException;
import com.polls.api.ErrorCode;
import com.polls.api.dto.Dtos.CastVoteResult;
import com.polls.api.dto.Dtos.OptionCountDto;
import com.polls.api.dto.Dtos.ResultsDto;
import com.polls.common.Chaos;
import com.polls.common.DbTimeouts;
import com.polls.common.db.DbRoute;
import com.polls.common.db.DbRouteContext;
import com.polls.common.db.ReadYourWritesTracker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.UUID;

/** Business logic shared by the gRPC and the REST transport. */
@Service
public class VoteLogic {
    /**
     * Vote + outbox event in ONE statement (one round trip, one transaction).
     * The CTE only produces a row when the vote row was really inserted, so a retry
     * (ON CONFLICT DO NOTHING) never emits a second event.
     */
    private static final String INSERT_VOTE_WITH_EVENT = """
            WITH v AS (
              INSERT INTO votes (poll_id, user_id, option_id) VALUES (?, ?, ?)
              ON CONFLICT (poll_id, user_id) DO NOTHING
              RETURNING poll_id
            )
            INSERT INTO outbox (event_id, aggregate_id, type, payload)
            SELECT ?::uuid, v.poll_id::text, 'VoteCast', ?::jsonb FROM v
            RETURNING id""";

    private static final String INSERT_VOTE = "INSERT INTO votes (poll_id, user_id, option_id) VALUES (?, ?, ?) "
            + "ON CONFLICT (poll_id, user_id) DO NOTHING RETURNING option_id";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final TransactionTemplate readTx;
    private final ResultsCache cache;
    private final VoteSettingsHolder settings;
    private final Counter redisIncrementSkipped;
    private final Counter duplicateVotes;
    private final Chaos chaos;
    private final ReadYourWritesTracker ryw;

    public VoteLogic(JdbcTemplate jdbc, PlatformTransactionManager txManager, TransactionTemplate tx,
                     ResultsCache cache, VoteSettingsHolder settings, MeterRegistry metrics, Chaos chaos,
                     ReadYourWritesTracker ryw) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.readTx = new TransactionTemplate(txManager);
        this.readTx.setReadOnly(true);
        this.readTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.cache = cache;
        this.settings = settings;
        this.chaos = chaos;
        this.ryw = ryw;
        this.redisIncrementSkipped = Counter.builder("votes.redis.increment.failures")
                .description("dual-write mode: votes saved in Postgres whose Redis increment failed")
                .register(metrics);
        this.duplicateVotes = Counter.builder("votes.duplicates")
                .description("Retries/duplicates blocked by PK(poll_id, user_id)")
                .register(metrics);
    }

    private record Outcome(boolean created, long optionId) {
    }

    /**
     * Idempotent by design: PK(poll_id, user_id) + ON CONFLICT DO NOTHING.
     * outbox mode: the counter update travels as an event that commits together with the vote,
     * so "vote saved but never counted" is impossible (Lecture 9: outbox, never a dual write).
     * The composite FK (poll_id, option_id) -> options rejects an option of another poll.
     */
    public CastVoteResult cast(long pollId, long userId, long optionId, long timeoutMs) {
        if (pollId <= 0 || userId <= 0 || optionId <= 0) {
            throw new ApiException(ErrorCode.INVALID_ARGUMENT, "poll_id, user_id and option_id must be positive");
        }
        chaos.before();
        boolean outbox = settings.get().outbox();
        Outcome outcome = tx.execute(status -> {
            DbTimeouts.apply(jdbc, timeoutMs);
            boolean inserted;
            if (outbox) {
                String eventId = UUID.randomUUID().toString();
                inserted = !jdbc.queryForList(INSERT_VOTE_WITH_EVENT, Long.class,
                        pollId, userId, optionId, eventId, payload(eventId, pollId, optionId, userId)).isEmpty();
            } else {
                inserted = !jdbc.queryForList(INSERT_VOTE, Long.class, pollId, userId, optionId).isEmpty();
            }
            if (inserted) return new Outcome(true, optionId);
            Long existing = jdbc.queryForObject(
                    "SELECT option_id FROM votes WHERE poll_id = ? AND user_id = ?", Long.class, pollId, userId);
            return new Outcome(false, existing);
        });

        if (outcome.created()) {
            chaos.crashPoint("after_commit");
            ryw.markWrite("poll:" + pollId);
            if (!outbox && !cache.incrementIfPresent(pollId, optionId)) {
                // After COMMIT. The vote is saved; only the reconciler can fix the counter now.
                redisIncrementSkipped.increment();
            }
            chaos.after();
            return new CastVoteResult("CREATED", pollId, optionId);
        }
        duplicateVotes.increment();
        if (outcome.optionId() == optionId) {
            return new CastVoteResult("ALREADY_VOTED_SAME", pollId, optionId);
        }
        throw new ApiException(ErrorCode.ALREADY_EXISTS,
                "user already voted for option " + outcome.optionId() + " in this poll");
    }

    /** created_at_ms is the producer's wall clock; counter-service uses it for "lag in seconds". */
    static String payload(String eventId, long pollId, long optionId, long userId) {
        return "{\"event_id\":\"" + eventId + "\",\"poll_id\":" + pollId + ",\"option_id\":" + optionId
                + ",\"user_id\":" + userId + ",\"created_at_ms\":" + System.currentTimeMillis() + "}";
    }

    /** Read path: L1 -> Redis -> Postgres (see ResultsCache). */
    public ResultsDto results(long pollId, long timeoutMs) {
        return results(pollId, timeoutMs, false);
    }

    public ResultsDto results(long pollId, long timeoutMs, boolean bypassCache) {
        if (pollId <= 0) throw new ApiException(ErrorCode.INVALID_ARGUMENT, "poll_id must be positive");
        chaos.before();
        if (bypassCache) {
            List<OptionCountDto> counts = countInDb(pollId, timeoutMs);
            if (counts.isEmpty()) throw new ApiException(ErrorCode.NOT_FOUND, "poll " + pollId + " not found");
            return ResultsCache.toResults(pollId, counts);
        }
        return cache.read(pollId, timeoutMs, () -> countInDb(pollId, timeoutMs));
    }

    private List<OptionCountDto> countInDb(long pollId, long timeoutMs) {
        DbRoute route = ryw.shouldReadPrimary("poll:" + pollId) ? DbRoute.PRIMARY : DbRoute.REPLICA;
        try (var ignored = DbRouteContext.use(route)) {
            return readTx.execute(status -> {
                DbTimeouts.apply(jdbc, timeoutMs);
                return jdbc.query(
                        "SELECT o.option_id, count(v.option_id) FROM options o "
                                + "LEFT JOIN votes v ON v.poll_id = o.poll_id AND v.option_id = o.option_id "
                                + "WHERE o.poll_id = ? GROUP BY o.option_id ORDER BY o.option_id",
                        (rs, i) -> new OptionCountDto(rs.getLong(1), rs.getLong(2)), pollId);
            });
        }
    }
}
