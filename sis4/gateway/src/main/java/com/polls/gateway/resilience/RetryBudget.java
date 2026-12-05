package com.polls.gateway.resilience;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Retry budget (Lecture 3: "retry budget ~10 % of successful traffic, then a circuit breaker").
 * Every success deposits ratio (0.1) of a token, every retry withdraws 1 token; capped at 20.
 * When a backend fails hard, successes stop, the budget drains after ~20 retries, and the gateway
 * stops multiplying the load on the sick service (3 attempts per call = 3x the traffic).
 * Kept in milli-tokens in one AtomicLong: lock-free on the hot path.
 */
@Component
public class RetryBudget {
    private static final long TOKEN = 1000;
    private static final long CAP = 20 * TOKEN;

    private final AtomicLong balance = new AtomicLong(CAP);
    private final Counter exhausted;

    public RetryBudget(MeterRegistry metrics) {
        this.exhausted = Counter.builder("gateway.retry.budget.exhausted").register(metrics);
        Gauge.builder("gateway.retry.budget.tokens", balance, b -> b.get() / (double) TOKEN).register(metrics);
    }

    public void onSuccess(double ratio) {
        long add = (long) (ratio * TOKEN);
        balance.getAndUpdate(b -> Math.min(CAP, b + add));
    }

    public boolean tryRetry() {
        while (true) {
            long b = balance.get();
            if (b < TOKEN) {
                exhausted.increment();
                return false;
            }
            if (balance.compareAndSet(b, b - TOKEN)) return true;
        }
    }

    double tokens() {
        return balance.get() / (double) TOKEN;
    }
}
