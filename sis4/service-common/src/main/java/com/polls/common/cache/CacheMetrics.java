package com.polls.common.cache;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * cache.gets{cache, level, result}: hit ratio per level.
 *   level = l1 | l2 | db,  result = hit | miss | stale | coalesced
 * Hit ratio of L2 = l2/hit / (l2/hit + l2/miss); DB load = cache.gets{level=db}.
 */
@Component
public class CacheMetrics {
    private final MeterRegistry metrics;

    public CacheMetrics(MeterRegistry metrics) {
        this.metrics = metrics;
    }

    public void record(String cache, String level, String result) {
        Counter.builder("cache.gets").tag("cache", cache).tag("level", level).tag("result", result)
                .register(metrics).increment();
    }
}
