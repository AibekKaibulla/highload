package com.polls.common.db;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Prevents read-your-writes anomalies when reading from an async replica:
 * after a write to a key (e.g. poll:{id} or creator:{id}), reads for that key
 * within rywWindowMs are pinned to the primary database.
 */
@Component
public class ReadYourWritesTracker {
    private static final Logger log = LoggerFactory.getLogger(ReadYourWritesTracker.class);

    private final DbRoutingProperties props;
    private final StringRedisTemplate redis;
    private final Map<String, Long> localExpiries = new ConcurrentHashMap<>();

    public ReadYourWritesTracker(DbRoutingProperties props, ObjectProvider<StringRedisTemplate> redisProvider) {
        this.props = props;
        this.redis = redisProvider.getIfAvailable();
    }

    public void markWrite(String scopeKey) {
        if (!props.isRywEnabled() || props.getRywWindowMs() <= 0) {
            return;
        }
        long expiry = System.currentTimeMillis() + props.getRywWindowMs();
        localExpiries.put(scopeKey, expiry);
        if (localExpiries.size() > 50_000) {
            long now = System.currentTimeMillis();
            localExpiries.entrySet().removeIf(e -> e.getValue() <= now);
        }
        if (redis != null) {
            try {
                redis.opsForValue().set("ryw:" + scopeKey, "1", Duration.ofMillis(props.getRywWindowMs()));
            } catch (RuntimeException e) {
                log.debug("Redis RYW mark failed (using local fallback): {}", e.getMessage());
            }
        }
    }

    public boolean shouldReadPrimary(String scopeKey) {
        if (!props.isRywEnabled() || props.getRywWindowMs() <= 0) {
            return false;
        }
        Long localExp = localExpiries.get(scopeKey);
        if (localExp != null) {
            if (localExp > System.currentTimeMillis()) {
                return true;
            }
            localExpiries.remove(scopeKey, localExp);
        }
        if (redis != null) {
            try {
                return Boolean.TRUE.equals(redis.hasKey("ryw:" + scopeKey));
            } catch (RuntimeException e) {
                log.debug("Redis RYW check failed: {}", e.getMessage());
            }
        }
        return false;
    }
}
