package com.polls.common.cache;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicReference;

@Component
public class CacheSettingsHolder {
    private final AtomicReference<CacheSettings> current;

    public CacheSettingsHolder(@Value("${app.cache.mode:l1}") String mode,
                               @Value("${app.cache.l1-ttl-ms:1000}") long l1TtlMs,
                               @Value("${app.cache.coalesce:true}") boolean coalesce) {
        this.current = new AtomicReference<>(new CacheSettings(mode, l1TtlMs, coalesce));
    }

    public CacheSettings get() {
        return current.get();
    }

    public void set(CacheSettings next) {
        current.set(next);
    }
}
