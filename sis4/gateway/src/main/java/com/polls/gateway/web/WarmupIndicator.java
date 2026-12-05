package com.polls.gateway.web;

import com.polls.api.diag.Warmup;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Health indicator "warmup", part of the readiness group (application.yml):
 * OUT_OF_SERVICE until the JIT warm-up has run (see Warmup). app.warmup.seconds=0 disables it.
 */
@Component("warmup")
public class WarmupIndicator implements HealthIndicator {
    private final Warmup warmup = new Warmup();
    private final ObjectProvider<Warmup.Task> tasks;
    private final long seconds;
    private final int threads;

    public WarmupIndicator(ObjectProvider<Warmup.Task> tasks,
                           @Value("${app.warmup.seconds:0}") long seconds,
                           @Value("${app.warmup.threads:4}") int threads) {
        this.tasks = tasks;
        this.seconds = seconds;
        this.threads = threads;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        List<Warmup.Task> list = tasks.orderedStream().toList();
        warmup.start(list, Duration.ofSeconds(seconds), threads);
    }

    @Override
    public Health health() {
        Health.Builder b = warmup.done() ? Health.up() : Health.outOfService();
        return b.withDetail("calls", warmup.calls()).withDetail("errors", warmup.errors()).build();
    }
}
