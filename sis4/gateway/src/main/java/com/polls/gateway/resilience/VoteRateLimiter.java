package com.polls.gateway.resilience;

import com.polls.api.ErrorCode;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Per-user token bucket for POST /votes, kept in Redis so the limit is global: with N gateway
 * pods a local limiter would allow N x the limit, and N changes with the HPA.
 * The script reads the time from Redis (TIME), not from the gateway pods, whose clocks differ
 * (Lecture 10: never compare raw wall clocks of different machines).
 * Fail-open: if Redis is slow/down (own breaker), votes are not limited. A missing limiter costs
 * fairness, a failing limiter would cost every vote.
 */
@Component
public class VoteRateLimiter {
    private static final DefaultRedisScript<Long> BUCKET = new DefaultRedisScript<>("""
            local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
            local t = redis.call('TIME')
            local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
            local tokens = tonumber(b[1]) or burst
            local ts = tonumber(b[2]) or now
            tokens = math.min(burst, tokens + (now - ts) * rate / 1000)
            local allowed = 0
            if tokens >= 1 then tokens = tokens - 1; allowed = 1 end
            redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
            redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
            return allowed
            """, Long.class);

    private final StringRedisTemplate redis;
    private final CircuitBreaker breaker;
    private final MeterRegistry metrics;

    public VoteRateLimiter(StringRedisTemplate redis, MeterRegistry metrics) {
        this.redis = redis;
        this.metrics = metrics;
        this.breaker = CircuitBreaker.of("redis-ratelimit", CircuitBreakerConfig.custom()
                .slidingWindowSize(50).minimumNumberOfCalls(20).failureRateThreshold(50)
                .waitDurationInOpenState(Duration.ofSeconds(5)).build());
    }

    public void check(long userId, ResilienceSettings s) {
        if (!s.rateLimit()) return;
        Long allowed;
        try {
            allowed = breaker.executeSupplier(() -> redis.execute(BUCKET, List.of("rl:vote:" + userId),
                    String.valueOf(s.votesPerSecond()), String.valueOf(s.voteBurst())));
        } catch (CallNotPermittedException | org.springframework.dao.DataAccessException e) {
            count("fail_open");
            return;
        } catch (RuntimeException e) {
            count("fail_open");
            return;
        }
        if (allowed != null && allowed == 0) {
            count("limited");
            throw new RejectedException(ErrorCode.RESOURCE_EXHAUSTED, "rate_limited",
                    "too many votes from this user, slow down");
        }
        count("allowed");
    }

    private void count(String result) {
        Counter.builder("gateway.ratelimit").tag("result", result).register(metrics).increment();
    }
}
