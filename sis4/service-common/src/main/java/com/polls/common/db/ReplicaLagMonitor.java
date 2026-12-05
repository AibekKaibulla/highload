package com.polls.common.db;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;

import javax.sql.DataSource;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Periodically measures streaming replica replay lag and acts as a circuit breaker:
 * when the replica is down or lag exceeds maxLagMs, reads fall back to primary.
 */
public class ReplicaLagMonitor {
    private static final Logger log = LoggerFactory.getLogger(ReplicaLagMonitor.class);

    private static final String LAG_SQL = """
            SELECT pg_is_in_recovery(),
                   CASE
                     WHEN pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0
                     ELSE COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())) * 1000, 0)::bigint
                   END AS lag_ms
            """;

    private final DbRoutingProperties props;
    private final JdbcTemplate probeJdbc;
    private final AtomicLong lagMs = new AtomicLong(0);
    private final AtomicBoolean healthy = new AtomicBoolean(false);

    public ReplicaLagMonitor(DbRoutingProperties props, DataSource replicaProbeDataSource, MeterRegistry metrics) {
        this.props = props;
        this.probeJdbc = replicaProbeDataSource != null ? new JdbcTemplate(replicaProbeDataSource) : null;
        if (this.probeJdbc != null && props.isReplicaEnabled()) {
            poll();
        }
        Gauge.builder("db.replica.lag.ms", lagMs, AtomicLong::doubleValue)
                .description("PostgreSQL streaming replica replay lag in milliseconds")
                .register(metrics);
        Gauge.builder("db.replica.healthy", healthy, h -> h.get() ? 1.0 : 0.0)
                .description("1 if replica is reachable and within lag threshold, 0 otherwise")
                .register(metrics);
    }

    @Scheduled(fixedDelayString = "${app.db.lag-poll-interval-ms:1000}")
    public void poll() {
        if (probeJdbc == null || !props.isReplicaEnabled()) {
            healthy.set(false);
            return;
        }
        try {
            var row = probeJdbc.queryForMap(LAG_SQL);
            boolean inRecovery = Boolean.TRUE.equals(row.get("pg_is_in_recovery"));
            long measuredLag = ((Number) row.get("lag_ms")).longValue();
            lagMs.set(Math.max(0, measuredLag));
            boolean ok = inRecovery && measuredLag <= props.getMaxLagMs();
            if (!ok && healthy.get()) {
                log.warn("Replica degraded (inRecovery={}, lagMs={}, maxLagMs={}); routing reads to primary",
                        inRecovery, measuredLag, props.getMaxLagMs());
            } else if (ok && !healthy.get()) {
                log.info("Replica healthy (lagMs={}); read routing enabled", measuredLag);
            }
            healthy.set(ok);
        } catch (RuntimeException e) {
            if (healthy.getAndSet(false)) {
                log.warn("Replica probe failed, routing reads to primary: {}", e.getMessage());
            }
        }
    }

    public boolean isHealthyForReads() {
        return props.isReplicaEnabled() && probeJdbc != null && healthy.get();
    }

    public long currentLagMs() {
        return lagMs.get();
    }
}
