package com.polls.common.cache;

/**
 * Cache layout used by the read paths. Changed at runtime with PUT /admin/cache so the
 * E1 experiment compares layouts on the same running pods (one variable at a time).
 *
 *  mode      none  -> every read goes to Postgres (baseline "no cache")
 *            redis -> Redis only (L2), cache-aside
 *            l1    -> Caffeine in the JVM (L1) in front of Redis (L2)
 *  l1TtlMs   freshness of an L1 entry (results: ~1 s, SIS1 accepts 1-2 s staleness)
 *  coalesce  single-flight per key inside the pod + a Redis lock across pods (stampede protection)
 */
public record CacheSettings(String mode, long l1TtlMs, boolean coalesce) {
    public CacheSettings {
        if (!"none".equals(mode) && !"redis".equals(mode) && !"l1".equals(mode)) {
            throw new IllegalArgumentException("mode must be none, redis or l1");
        }
        if (l1TtlMs < 0 || l1TtlMs > 600_000) throw new IllegalArgumentException("l1_ttl_ms must be 0..600000");
    }

    public boolean useRedis() {
        return !"none".equals(mode);
    }

    public boolean useL1() {
        return "l1".equals(mode) && l1TtlMs > 0;
    }
}
