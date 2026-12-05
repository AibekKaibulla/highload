package com.polls.gateway.resilience;

import com.polls.api.ApiException;
import com.polls.api.ErrorCode;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedBulkheadMetrics;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Circuit breaker + bulkhead per backend ("poll", "vote"), Resilience4j.
 *
 * Circuit breaker: 10 s time window, opens at >= 50 % failures (min 100 calls), stays open 5 s,
 * then 10 trial calls. Only UNAVAILABLE / DEADLINE_EXCEEDED / INTERNAL count as failures:
 * a 404 or 409 means the backend is healthy and answered correctly.
 * Why: when vote-service is down, every call would otherwise wait for its whole deadline
 * (250 ms) and occupy a gateway slot; with the breaker open it fails in microseconds.
 *
 * Bulkhead: semaphore, no waiting. Little's Law at the target: 3,000 votes/s x 10 ms = 30
 * concurrent calls; vote = 64 gives 2x headroom, poll = 32. When vote-service slows down,
 * at most 64 of the pod's in-flight slots (maxInflight = 400) can be stuck on it, so
 * GET /polls keeps working instead of being shed together with the votes.
 */
@Component
public class Guards {
    private static final Logger log = LoggerFactory.getLogger(Guards.class);

    private final CircuitBreakerRegistry breakers;
    private final BulkheadRegistry bulkheads;
    private final MeterRegistry metrics;

    public Guards(MeterRegistry metrics, @Value("${resilience.breaker-open-ms:5000}") long openMs) {
        CircuitBreakerConfig cb = CircuitBreakerConfig.custom()
                // 10 s time window, >= 100 calls. The first version used a 50-call window: ~0.5 s of
                // traffic per pod, so one CPU stall on the shared node (25 slow calls) opened the
                // breaker and turned it into a 5 s outage of all votes. A hard outage still trips it
                // in < 1 s (100 failed calls), a stall does not.
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.TIME_BASED)
                .slidingWindowSize(10)
                .minimumNumberOfCalls(100)
                .failureRateThreshold(50)
                .waitDurationInOpenState(Duration.ofMillis(openMs))
                .permittedNumberOfCallsInHalfOpenState(10)
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .recordException(Guards::isBackendFailure)
                .build();
        this.breakers = CircuitBreakerRegistry.of(cb);
        this.bulkheads = BulkheadRegistry.of(BulkheadConfig.custom().maxWaitDuration(Duration.ZERO).build());
        this.metrics = metrics;
        for (String b : new String[]{"poll", "vote"}) {
            breakers.circuitBreaker(b).getEventPublisher()
                    .onStateTransition(e -> log.warn("circuit breaker {}: {}", b, e.getStateTransition()));
        }
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(breakers).bindTo(metrics);
        TaggedBulkheadMetrics.ofBulkheadRegistry(bulkheads).bindTo(metrics);
    }

    static boolean isBackendFailure(Throwable t) {
        if (t instanceof RejectedException) return false;
        if (t instanceof ApiException a) {
            return a.code() == ErrorCode.UNAVAILABLE || a.code() == ErrorCode.DEADLINE_EXCEEDED
                    || a.code() == ErrorCode.INTERNAL;
        }
        return true;
    }

    /** Resize bulkheads at runtime (experiments). */
    void resize(ResilienceSettings s) {
        bulkhead("vote", s.voteBulkhead());
        bulkhead("poll", s.pollBulkhead());
    }

    private void bulkhead(String name, int max) {
        Bulkhead b = bulkheads.bulkhead(name, BulkheadConfig.custom().maxConcurrentCalls(max)
                .maxWaitDuration(Duration.ZERO).build());
        b.changeConfig(BulkheadConfig.custom().maxConcurrentCalls(max).maxWaitDuration(Duration.ZERO).build());
    }

    public <T> T run(String backend, ResilienceSettings s, Supplier<T> call) {
        Bulkhead bh = s.bulkhead() ? bulkheads.bulkhead(backend) : null;
        if (bh != null && !bh.tryAcquirePermission()) {
            reject(backend, "bulkhead_full");
            throw new RejectedException(ErrorCode.UNAVAILABLE, "bulkhead_full",
                    backend + "-service: too many calls in progress");
        }
        try {
            if (!s.circuitBreaker()) return call.get();
            CircuitBreaker cb = breakers.circuitBreaker(backend);
            if (!cb.tryAcquirePermission()) {
                reject(backend, "circuit_open");
                throw new RejectedException(ErrorCode.UNAVAILABLE, "circuit_open",
                        backend + "-service circuit is open, failing fast");
            }
            long start = System.nanoTime();
            try {
                T result = call.get();
                cb.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                return result;
            } catch (RuntimeException e) {
                cb.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, e);
                throw e;
            }
        } finally {
            if (bh != null) bh.onComplete();
        }
    }

    public CircuitBreaker.State state(String backend) {
        return breakers.circuitBreaker(backend).getState();
    }

    private void reject(String backend, String reason) {
        Counter.builder("gateway.rejected").tag("backend", backend).tag("reason", reason)
                .register(metrics).increment();
    }
}
