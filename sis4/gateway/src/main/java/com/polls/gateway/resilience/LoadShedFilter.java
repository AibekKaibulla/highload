package com.polls.gateway.resilience;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Load shedding at the edge: at most maxInflight public requests per pod. With virtual threads
 * nothing else bounds concurrency, so an overloaded pod would queue without limit and every
 * request would miss its deadline. Rejecting the excess at once (503 + Retry-After) keeps the
 * admitted requests fast. 400 = Little's Law at ~1,000 RPS per pod x 100 ms budget x 4 headroom.
 * The readiness/metrics endpoints are never shed (Kubernetes must still see the pod).
 */
@Component
public class LoadShedFilter extends OncePerRequestFilter {
    private final ResilienceHolder settings;
    private final AtomicInteger inflight = new AtomicInteger();
    private final Counter shed;

    public LoadShedFilter(ResilienceHolder settings, MeterRegistry metrics) {
        this.settings = settings;
        this.shed = Counter.builder("gateway.rejected").tag("backend", "edge").tag("reason", "load_shed")
                .register(metrics);
        Gauge.builder("gateway.inflight", inflight, AtomicInteger::get).register(metrics);
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getRequestURI().startsWith("/v1/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        int max = settings.get().maxInflight();
        int now = inflight.incrementAndGet();
        try {
            if (max > 0 && now > max) {
                shed.increment();
                res.setStatus(503);
                res.setHeader("Retry-After", "1");
                res.setContentType("application/json");
                res.getWriter().write("{\"error\":{\"code\":\"UNAVAILABLE\",\"message\":\"overloaded, retry later\"}}");
                return;
            }
            chain.doFilter(req, res);
        } finally {
            inflight.decrementAndGet();
        }
    }
}
