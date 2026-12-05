package com.polls.common.db;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.junit.jupiter.api.Assertions.*;

class DbRoutingTest {

    private static final ObjectProvider<StringRedisTemplate> NO_REDIS = new ObjectProvider<>() {
        @Override public StringRedisTemplate getObject(Object... args) { return null; }
        @Override public StringRedisTemplate getIfAvailable() { return null; }
        @Override public StringRedisTemplate getIfUnique() { return null; }
        @Override public StringRedisTemplate getObject() { return null; }
    };

    @Test
    void defaultsToPrimaryAndFallsBackWhenReplicaUnhealthy() {
        DbRoutingProperties props = new DbRoutingProperties();
        props.setReplicaEnabled(true);
        ReplicaLagMonitor monitor = new ReplicaLagMonitor(props, null, new SimpleMeterRegistry());
        DbRoutingDataSource ds = new DbRoutingDataSource(monitor, new SimpleMeterRegistry());

        assertEquals(DbRoutingDataSource.PRIMARY_KEY, ds.determineCurrentLookupKey());
        try (var ignored = DbRouteContext.useReplica()) {
            // Probe datasource is null -> unhealthy -> must fall back to primary
            assertEquals(DbRoutingDataSource.PRIMARY_KEY, ds.determineCurrentLookupKey());
        }
        assertEquals(DbRoutingDataSource.PRIMARY_KEY, ds.determineCurrentLookupKey());
    }

    @Test
    void readYourWritesExpiresAfterWindow() throws InterruptedException {
        DbRoutingProperties props = new DbRoutingProperties();
        props.setRywEnabled(true);
        props.setRywWindowMs(80);
        ReadYourWritesTracker tracker = new ReadYourWritesTracker(props, NO_REDIS);

        assertFalse(tracker.shouldReadPrimary("poll:42"));
        tracker.markWrite("poll:42");
        assertTrue(tracker.shouldReadPrimary("poll:42"));
        Thread.sleep(110);
        assertFalse(tracker.shouldReadPrimary("poll:42"));
    }
}
