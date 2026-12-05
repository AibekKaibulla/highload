package com.polls.common.cache;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * Every Redis call of a service goes through here. Redis is a cache, so a failure is never
 * fatal: the caller gets the fallback and reads Postgres.
 *
 * Why a circuit breaker on top of the 50 ms client timeout: when Redis hangs, each request
 * would still pay 50 ms before falling back (Lecture 5: "a cache that hangs is worse than a
 * cache that is missing"). After 50 % of the last 50 calls fail, the breaker opens and calls
 * skip Redis instantly for 5 s, then 5 trial calls decide whether to close it again.
 */
@Component
public class RedisGuard {
    private static final Logger log = LoggerFactory.getLogger(RedisGuard.class);

    private final CircuitBreaker breaker;
    private final MeterRegistry metrics;

    public RedisGuard(MeterRegistry metrics,
                      @Value("${app.redis-breaker.window:50}") int window,
                      @Value("${app.redis-breaker.failure-rate:50}") float failureRate,
                      @Value("${app.redis-breaker.open-ms:5000}") long openMs) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(window)
                .minimumNumberOfCalls(Math.min(window, 20))
                .failureRateThreshold(failureRate)
                .slowCallDurationThreshold(Duration.ofMillis(50))
                .slowCallRateThreshold(80)
                .waitDurationInOpenState(Duration.ofMillis(openMs))
                .permittedNumberOfCallsInHalfOpenState(5)
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .build();
        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(config);
        this.breaker = registry.circuitBreaker("redis");
        this.metrics = metrics;
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(metrics);
        breaker.getEventPublisher().onStateTransition(e -> log.warn("Redis circuit breaker: {}", e.getStateTransition()));
    }

    /** Runs op; on any failure (or open breaker) returns fallback. */
    public <T> T call(String op, Supplier<T> action, T fallback) {
        try {
            return breaker.executeSupplier(action);
        } catch (CallNotPermittedException e) {
            count(op, "breaker_open");
            return fallback;
        } catch (RuntimeException e) {
            count(op, "error");
            log.debug("Redis {} failed: {}", op, e.getMessage());
            return fallback;
        }
    }

    public void run(String op, Runnable action) {
        call(op, () -> {
            action.run();
            return null;
        }, null);
    }

    public boolean isOpen() {
        return breaker.getState() == CircuitBreaker.State.OPEN || breaker.getState() == CircuitBreaker.State.FORCED_OPEN;
    }

    private void count(String op, String reason) {
        Counter.builder("cache.redis.skipped").tag("op", op).tag("reason", reason).register(metrics).increment();
    }
}
