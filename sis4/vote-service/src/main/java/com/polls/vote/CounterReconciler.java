package com.polls.vote;

import com.polls.common.db.DbRouteContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Backstop: Postgres is the source of truth, Redis is a fast copy.
 * With the outbox the counters are exact in normal operation; this job repairs the rare cases
 * that remain: a hash rebuilt while events for the same poll were in flight (skipped because
 * the hash was absent), a dedupe key evicted under memory pressure, Redis restarted.
 * Staleness bound of those cases = interval (60 s). Turned off in crash tests (PUT /admin/votes).
 */
@Component
public class CounterReconciler {
    private static final Logger log = LoggerFactory.getLogger(CounterReconciler.class);

    private final JdbcTemplate jdbc;
    private final ResultsCache cache;
    private final VoteSettingsHolder settings;
    private final int windowSeconds;

    public CounterReconciler(JdbcTemplate jdbc, ResultsCache cache, VoteSettingsHolder settings,
                             @Value("${reconciler.window-seconds:120}") int windowSeconds) {
        this.jdbc = jdbc;
        this.cache = cache;
        this.settings = settings;
        this.windowSeconds = windowSeconds;
    }

    @Scheduled(fixedDelayString = "${reconciler.interval-ms:60000}", initialDelay = 30_000)
    public void reconcile() {
        if (!settings.get().reconciler()) return;
        try (var ignored = DbRouteContext.usePrimary()) {
            Map<Long, Map<String, String>> byPoll = new HashMap<>();
            // Includes options with 0 votes, so a rebuilt hash is complete.
            jdbc.query("SELECT o.poll_id, o.option_id, count(v.option_id) FROM options o "
                            + "LEFT JOIN votes v ON v.poll_id = o.poll_id AND v.option_id = o.option_id "
                            + "WHERE o.poll_id IN (SELECT DISTINCT poll_id FROM votes "
                            + "                    WHERE created_at > now() - (? * interval '1 second')) "
                            + "GROUP BY o.poll_id, o.option_id",
                    rs -> {
                        byPoll.computeIfAbsent(rs.getLong(1), k -> new HashMap<>())
                                .put(String.valueOf(rs.getLong(2)), String.valueOf(rs.getLong(3)));
                    }, windowSeconds);
            byPoll.forEach(cache::overwrite);
            if (!byPoll.isEmpty()) log.info("Reconciled counters for {} active poll(s)", byPoll.size());
        } catch (RuntimeException e) {
            log.warn("Reconciler run failed, will retry next interval: {}", e.getMessage());
        }
    }
}
