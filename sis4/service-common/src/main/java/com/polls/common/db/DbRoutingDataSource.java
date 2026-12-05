package com.polls.common.db;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.datasource.lookup.AbstractRoutingDataSource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Routes SQL calls to "primary" by default, or "replica" only when explicitly requested
 * (via DbRouteContext or read-only transaction) AND the replica is healthy and within lag threshold.
 */
public class DbRoutingDataSource extends AbstractRoutingDataSource {
    public static final String PRIMARY_KEY = "primary";
    public static final String REPLICA_KEY = "replica";

    private final ReplicaLagMonitor lagMonitor;
    private final Counter primaryWriteOrDefault;
    private final Counter primaryFallback;
    private final Counter replicaRouted;

    public DbRoutingDataSource(ReplicaLagMonitor lagMonitor, MeterRegistry metrics) {
        this.lagMonitor = lagMonitor;
        this.primaryWriteOrDefault = Counter.builder("db.routing.calls")
                .tag("target", PRIMARY_KEY)
                .tag("reason", "default_or_write")
                .register(metrics);
        this.primaryFallback = Counter.builder("db.routing.calls")
                .tag("target", PRIMARY_KEY)
                .tag("reason", "replica_degraded")
                .register(metrics);
        this.replicaRouted = Counter.builder("db.routing.calls")
                .tag("target", REPLICA_KEY)
                .tag("reason", "read_only")
                .register(metrics);
    }

    @Override
    protected Object determineCurrentLookupKey() {
        DbRoute explicit = DbRouteContext.current();
        if (explicit == DbRoute.PRIMARY) {
            primaryWriteOrDefault.increment();
            return PRIMARY_KEY;
        }
        boolean wantsReplica = explicit == DbRoute.REPLICA
                || TransactionSynchronizationManager.isCurrentTransactionReadOnly();
        if (!wantsReplica) {
            primaryWriteOrDefault.increment();
            return PRIMARY_KEY;
        }
        if (lagMonitor.isHealthyForReads()) {
            replicaRouted.increment();
            return REPLICA_KEY;
        }
        primaryFallback.increment();
        return PRIMARY_KEY;
    }
}
