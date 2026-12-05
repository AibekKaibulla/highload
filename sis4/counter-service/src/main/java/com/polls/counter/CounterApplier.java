package com.polls.counter;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Applies a batch of VoteCast events to the Redis counters in ONE Lua script, i.e. atomically:
 * "deduplicate by event ID in the same transaction" (Lecture 9) where the transaction is the script.
 *
 * For every event: SET evt:{event_id} NX EX 120 -> only if it was new, add +1 to (poll, option).
 * Then one HINCRBY per distinct (poll, option) in the batch: a hot poll with 400 votes in a batch
 * costs one HINCRBY, not 400. HINCRBY only touches an existing hash (a missing hash is rebuilt
 * from Postgres by the next reader, and that count already includes these votes).
 *
 * Dedupe window: duplicates come from relay re-sends (crash after ack, before COMMIT) and consumer
 * re-delivery (crash before the offset commit). Both arrive within seconds, so 120 s is enough.
 * Memory at the 3,000 votes/s target: 3,000 x 120 s x ~90 B = ~32 MB (Redis maxmemory = 64 MB).
 */
@Component
public class CounterApplier {
    public record Result(long applied, long duplicates, long absent) {
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static final DefaultRedisScript<List> APPLY = new DefaultRedisScript<>("""
            local ttl, dedupe = ARGV[1], ARGV[2]
            local dup, applied, absent = 0, 0, 0
            local deltas = {}
            for i = 3, #ARGV, 3 do
              local fresh = true
              if dedupe == '1' then
                fresh = redis.call('SET', 'evt:' .. ARGV[i], '1', 'NX', 'EX', ttl)
              end
              if fresh then
                local k = ARGV[i + 1] .. '|' .. ARGV[i + 2]
                deltas[k] = (deltas[k] or 0) + 1
              else
                dup = dup + 1
              end
            end
            for k, d in pairs(deltas) do
              local sep = string.find(k, '|', 1, true)
              local key = 'poll:' .. string.sub(k, 1, sep - 1) .. ':counts'
              if redis.call('EXISTS', key) == 1 then
                redis.call('HINCRBY', key, string.sub(k, sep + 1), d)
                applied = applied + d
              else
                absent = absent + d
              end
            end
            return {applied, dup, absent}
            """, List.class);

    private final StringRedisTemplate redis;
    private final long dedupeTtlSeconds;

    public CounterApplier(StringRedisTemplate redis, @Value("${app.dedupe-ttl-seconds:120}") long dedupeTtlSeconds) {
        this.redis = redis;
        this.dedupeTtlSeconds = dedupeTtlSeconds;
    }

    @SuppressWarnings("unchecked")
    public Result apply(List<VoteEvent> events, boolean dedupe) {
        List<String> args = new ArrayList<>(2 + events.size() * 3);
        args.add(String.valueOf(dedupeTtlSeconds));
        args.add(dedupe ? "1" : "0");
        for (VoteEvent e : events) {
            args.add(e.eventId());
            args.add(String.valueOf(e.pollId()));
            args.add(String.valueOf(e.optionId()));
        }
        List<Long> r = redis.execute(APPLY, List.of(), args.toArray());
        return new Result(r.get(0), r.get(1), r.get(2));
    }
}
