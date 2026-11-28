package com.polls.common.db;

/**
 * Explicit per-call database routing context.
 * Primary is always the default; replica is opt-in for lag-tolerant reads.
 */
public final class DbRouteContext {
    private static final ThreadLocal<DbRoute> CURRENT = new ThreadLocal<>();

    private DbRouteContext() {
    }

    public static DbRoute current() {
        return CURRENT.get();
    }

    public static Scope use(DbRoute route) {
        DbRoute prev = CURRENT.get();
        CURRENT.set(route);
        return () -> {
            if (prev == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(prev);
            }
        };
    }

    public static Scope useReplica() {
        return use(DbRoute.REPLICA);
    }

    public static Scope usePrimary() {
        return use(DbRoute.PRIMARY);
    }

    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
