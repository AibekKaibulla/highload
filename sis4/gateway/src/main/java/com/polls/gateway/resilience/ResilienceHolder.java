package com.polls.gateway.resilience;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicReference;

@Component
public class ResilienceHolder {
    private final AtomicReference<ResilienceSettings> current;
    private final Guards guards;

    public ResilienceHolder(ResilienceSettings initial, Guards guards) {
        this.current = new AtomicReference<>(initial);
        this.guards = guards;
        guards.resize(initial);
    }

    public ResilienceSettings get() {
        return current.get();
    }

    public void set(ResilienceSettings next) {
        guards.resize(next);
        current.set(next);
    }
}
