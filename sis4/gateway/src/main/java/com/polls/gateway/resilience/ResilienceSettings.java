package com.polls.gateway.resilience;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Switches for the SIS4 resilience patterns, so the experiments can turn one on/off at a time
 * (PUT /admin/resilience). Defaults in application.yml.
 *
 *  circuitBreaker   per backend: >= 50 % failures of the last 50 calls -> open 5 s -> fail fast
 *  bulkhead         per backend: max concurrent calls (vote / poll), excess rejected at once
 *  retryBudget      retries allowed only up to ~10 % of successful calls (no retry storms)
 *  rateLimit        per-user token bucket for votes in Redis (global across gateway pods)
 *  staleFallback    GET poll/results serve the last good copy when the backend is unavailable
 *  maxInflight      load shedding: public requests in progress per pod; above it -> 503 at once
 */
@ConfigurationProperties(prefix = "resilience")
public record ResilienceSettings(
        boolean circuitBreaker,
        boolean bulkhead,
        int voteBulkhead,
        int pollBulkhead,
        boolean retryBudget,
        double retryRatio,
        boolean rateLimit,
        double votesPerSecond,
        int voteBurst,
        boolean staleFallback,
        int maxInflight) {

    public ResilienceSettings {
        if (voteBulkhead < 1 || pollBulkhead < 1) throw new IllegalArgumentException("bulkheads must be >= 1");
        if (retryRatio < 0 || retryRatio > 1) throw new IllegalArgumentException("retry_ratio must be 0..1");
        if (votesPerSecond <= 0 || voteBurst < 1) throw new IllegalArgumentException("invalid rate limit");
        if (maxInflight < 0) throw new IllegalArgumentException("max_inflight must be >= 0 (0 = off)");
    }
}
