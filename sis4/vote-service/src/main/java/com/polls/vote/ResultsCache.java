package com.polls.vote;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.polls.api.ApiException;
import com.polls.api.ErrorCode;
import com.polls.api.dto.Dtos.OptionCountDto;
import com.polls.api.dto.Dtos.ResultsDto;
import com.polls.common.cache.CacheMetrics;
import com.polls.common.cache.CacheSettings;
import com.polls.common.cache.CacheSettingsHolder;
import com.polls.common.cache.CountsKeys;
import com.polls.common.cache.L1Cache;
import com.polls.common.cache.RedisGuard;
import com.polls.common.cache.Ttl;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Read path of GET /results: L1 (Caffeine, ~1 s) -> L2 (Redis hash) -> Postgres.
 *
 * Stampede protection (Lecture 5), two layers:
 *  - in the pod: single-flight. Concurrent misses for one poll share one future, so 500
 *    concurrent readers of an expired hot poll cause 1 Redis/DB load per pod, not 500;
 *  - across pods: SET lock NX PX 2000. Only the lock owner counts in Postgres; the others
 *    re-read Redis every 20 ms (3 times), then serve a stale L1 copy, and only then hit the DB.
 * Degradation: if Postgres fails and the pod has an L1 copy (up to 10 s old), that copy is served.
 */
@Component
public class ResultsCache implements L1Cache {
    private static final long STALE_LIMIT_MS = 10_000;
    private static final String CACHE = "results";

    private record Entry(ResultsDto value, long loadedNanos) {
        long ageMs() {
            return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - loadedNanos);
        }
    }

    private final StringRedisTemplate redis;
    private final RedisGuard guard;
    private final CacheSettingsHolder settings;
    private final CacheMetrics metrics;
    private final Duration countsTtl;
    private final Cache<Long, Entry> l1 = Caffeine.newBuilder()
            .maximumSize(10_000)
            .expireAfterWrite(Duration.ofMillis(STALE_LIMIT_MS))
            .build();
    private final ConcurrentHashMap<Long, CompletableFuture<ResultsDto>> inflight = new ConcurrentHashMap<>();

    public ResultsCache(StringRedisTemplate redis, RedisGuard guard, CacheSettingsHolder settings,
                        CacheMetrics metrics, @Value("${app.cache.counts-ttl:10m}") Duration countsTtl) {
        this.redis = redis;
        this.guard = guard;
        this.settings = settings;
        this.metrics = metrics;
        this.countsTtl = countsTtl;
    }

    public ResultsDto read(long pollId, long timeoutMs, Supplier<List<OptionCountDto>> db) {
        CacheSettings s = settings.get();
        if (!s.useRedis()) {
            metrics.record(CACHE, "db", "miss");
            return fromDb(pollId, db);
        }
        Entry e = l1.getIfPresent(pollId);
        if (s.useL1()) {
            if (e != null && e.ageMs() < s.l1TtlMs()) {
                metrics.record(CACHE, "l1", "hit");
                return e.value();
            }
            metrics.record(CACHE, "l1", "miss");
        }
        try {
            if (!s.coalesce()) return loadL2(pollId, s, db);
            return singleFlight(pollId, timeoutMs, () -> loadL2(pollId, s, db));
        } catch (ApiException ex) {
            // Graceful degradation: Postgres/Redis failed, but this pod saw the result < 10 s ago.
            if (e != null && (ex.code() == ErrorCode.UNAVAILABLE || ex.code() == ErrorCode.DEADLINE_EXCEEDED)) {
                metrics.record(CACHE, "l1", "stale");
                return e.value();
            }
            throw ex;
        }
    }

    private ResultsDto singleFlight(long pollId, long timeoutMs, Supplier<ResultsDto> loader) {
        CompletableFuture<ResultsDto> mine = new CompletableFuture<>();
        CompletableFuture<ResultsDto> leader = inflight.putIfAbsent(pollId, mine);
        if (leader != null) {
            metrics.record(CACHE, "l2", "coalesced");
            try {
                return leader.get(Math.max(1, timeoutMs), TimeUnit.MILLISECONDS);
            } catch (ExecutionException ex) {
                if (ex.getCause() instanceof ApiException api) throw api;
                throw new ApiException(ErrorCode.UNAVAILABLE, "results load failed: " + ex.getCause());
            } catch (TimeoutException ex) {
                throw new ApiException(ErrorCode.DEADLINE_EXCEEDED, "waited too long for a shared load");
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new ApiException(ErrorCode.UNAVAILABLE, "interrupted");
            }
        }
        try {
            ResultsDto r = loader.get();
            mine.complete(r);
            return r;
        } catch (RuntimeException ex) {
            mine.completeExceptionally(ex);
            throw ex;
        } finally {
            inflight.remove(pollId, mine);
        }
    }

    private ResultsDto loadL2(long pollId, CacheSettings s, Supplier<List<OptionCountDto>> db) {
        String key = CountsKeys.counts(pollId);
        Map<Object, Object> hash = guard.call("hgetall", () -> redis.opsForHash().entries(key), null);
        if (hash == null) {
            // Redis down or breaker open: straight to Postgres, nothing to write back.
            metrics.record(CACHE, "db", "redis_down");
            return putL1(pollId, fromDb(pollId, db));
        }
        if (!hash.isEmpty()) {
            metrics.record(CACHE, "l2", "hit");
            return putL1(pollId, parse(pollId, hash));
        }
        metrics.record(CACHE, "l2", "miss");
        if (Boolean.TRUE.equals(guard.call("nf", () -> redis.hasKey(CountsKeys.notFound(pollId)), false))) {
            metrics.record(CACHE, "l2", "hit_negative");
            throw notFound(pollId);
        }

        String token = null;
        if (s.coalesce()) {
            String candidate = UUID.randomUUID().toString();
            Boolean got = guard.call("lock", () -> redis.opsForValue()
                    .setIfAbsent(CountsKeys.lock(pollId), candidate, Duration.ofMillis(2000)), true);
            if (Boolean.TRUE.equals(got)) {
                token = candidate;
            } else {
                for (int i = 0; i < 3; i++) {
                    sleep(20);
                    Map<Object, Object> again = guard.call("hgetall", () -> redis.opsForHash().entries(key), null);
                    if (again != null && !again.isEmpty()) {
                        metrics.record(CACHE, "l2", "hit_after_wait");
                        return putL1(pollId, parse(pollId, again));
                    }
                }
                Entry stale = l1.getIfPresent(pollId);
                if (stale != null) {
                    metrics.record(CACHE, "l1", "stale");
                    return stale.value();
                }
            }
        }
        try {
            metrics.record(CACHE, "db", "miss");
            List<OptionCountDto> counts = db.get();
            if (counts.isEmpty()) {
                guard.run("nf_set", () -> redis.opsForValue().set(CountsKeys.notFound(pollId), "1", Duration.ofSeconds(30)));
                throw notFound(pollId);
            }
            List<String> args = new ArrayList<>(1 + counts.size() * 2);
            args.add(String.valueOf(Ttl.jitter(countsTtl).toMillis()));
            counts.forEach(c -> {
                args.add(String.valueOf(c.optionId()));
                args.add(String.valueOf(c.count()));
            });
            guard.call("fill", () -> redis.execute(CountsKeys.FILL_IF_ABSENT, List.of(key), args.toArray()), 0L);
            return putL1(pollId, toResults(pollId, counts));
        } finally {
            if (token != null) {
                String t = token;
                guard.call("unlock", () -> redis.execute(CountsKeys.UNLOCK, List.of(CountsKeys.lock(pollId)), t), 0L);
            }
        }
    }

    private ResultsDto fromDb(long pollId, Supplier<List<OptionCountDto>> db) {
        List<OptionCountDto> counts = db.get();
        if (counts.isEmpty()) throw notFound(pollId);
        return toResults(pollId, counts);
    }

    private ResultsDto putL1(long pollId, ResultsDto r) {
        l1.put(pollId, new Entry(r, System.nanoTime()));
        return r;
    }

    /** Dual-write mode only: +1 after the vote commit (the gap the outbox closes). */
    public boolean incrementIfPresent(long pollId, long optionId) {
        Long applied = guard.call("incr", () -> redis.execute(CountsKeys.INCR_IF_EXISTS,
                List.of(CountsKeys.counts(pollId)), String.valueOf(optionId), "1"), null);
        return applied != null;
    }

    /** Reconciler: DB truth replaces the hash. */
    public void overwrite(long pollId, Map<String, String> counts) {
        List<String> args = new ArrayList<>(1 + counts.size() * 2);
        args.add(String.valueOf(Ttl.jitter(countsTtl).toMillis()));
        counts.forEach((k, v) -> {
            args.add(k);
            args.add(v);
        });
        guard.call("overwrite", () -> redis.execute(CountsKeys.OVERWRITE,
                List.of(CountsKeys.counts(pollId)), args.toArray()), 0L);
    }

    @Override
    public void clear() {
        l1.invalidateAll();
    }

    static ResultsDto parse(long pollId, Map<Object, Object> hash) {
        List<OptionCountDto> counts = hash.entrySet().stream()
                .map(en -> new OptionCountDto(Long.parseLong(en.getKey().toString()),
                        Long.parseLong(en.getValue().toString())))
                .sorted(Comparator.comparingLong(OptionCountDto::optionId))
                .toList();
        return toResults(pollId, counts);
    }

    static ResultsDto toResults(long pollId, List<OptionCountDto> counts) {
        long total = counts.stream().mapToLong(OptionCountDto::count).sum();
        return new ResultsDto(pollId, total, counts);
    }

    private static ApiException notFound(long pollId) {
        return new ApiException(ErrorCode.NOT_FOUND, "poll " + pollId + " not found");
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ApiException(ErrorCode.UNAVAILABLE, "interrupted");
        }
    }
}
