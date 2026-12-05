package com.polls.common.cache;

import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * Redis layout of the result counters, shared by poll-service (warm on create) and vote-service.
 * counter-service keeps its own copy of the apply script (separate deployable).
 *
 *   poll:{id}:counts  HASH option_id -> count, TTL ~10 min with jitter
 *   poll:{id}:nf      "poll does not exist", TTL 30 s (negative cache against penetration)
 *   lock:counts:{id}  rebuild lock, PX 2000 (stampede protection across pods)
 */
public final class CountsKeys {
    private CountsKeys() {
    }

    public static String counts(long pollId) {
        return "poll:" + pollId + ":counts";
    }

    public static String notFound(long pollId) {
        return "poll:" + pollId + ":nf";
    }

    public static String lock(long pollId) {
        return "lock:counts:" + pollId;
    }

    /**
     * HINCRBY only if the hash exists. HINCRBY on a missing key would create a hash that holds
     * one option with count 1: a reader would take that partial hash as the full result.
     * When the hash is missing, the next reader rebuilds it from Postgres (which has the vote).
     * Returns 1 if applied, 0 if skipped.
     */
    public static final RedisScript<Long> INCR_IF_EXISTS = new DefaultRedisScript<>("""
            if redis.call('EXISTS', KEYS[1]) == 1 then
              redis.call('HINCRBY', KEYS[1], ARGV[1], ARGV[2])
              return 1
            end
            return 0
            """, Long.class);

    /**
     * Rebuild: write all counts + TTL in one step, but only if nobody created the hash meanwhile
     * (a newer writer wins; SET-on-write races are avoided). ARGV[1] = ttl ms, then field/value pairs.
     */
    public static final RedisScript<Long> FILL_IF_ABSENT = new DefaultRedisScript<>("""
            if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
            redis.call('HSET', KEYS[1], unpack(ARGV, 2))
            redis.call('PEXPIRE', KEYS[1], ARGV[1])
            return 1
            """, Long.class);

    /** Reconciler: replace the hash with the DB truth + TTL, atomically. ARGV as in FILL_IF_ABSENT. */
    public static final RedisScript<Long> OVERWRITE = new DefaultRedisScript<>("""
            redis.call('DEL', KEYS[1])
            redis.call('HSET', KEYS[1], unpack(ARGV, 2))
            redis.call('PEXPIRE', KEYS[1], ARGV[1])
            return 1
            """, Long.class);

    /** Release a lock only if we still own it (the lease may have expired and been taken). */
    public static final RedisScript<Long> UNLOCK = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
            return 0
            """, Long.class);
}
