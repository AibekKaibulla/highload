package com.polls.counter;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Crash-test switches (GET/PUT /admin/counter):
 *  dedupe            drop events whose event_id was already applied (the fix)
 *  crash_after_apply halt the JVM after Redis was updated but before the offsets are committed
 *                    (the "kill between process and commit" test of Practice 9)
 */
@Component
public class CounterSettings {
    public record Settings(boolean dedupe, boolean crashAfterApply) {
    }

    private final AtomicReference<Settings> current;

    public CounterSettings(@Value("${app.dedupe:true}") boolean dedupe) {
        this.current = new AtomicReference<>(new Settings(dedupe, false));
    }

    public Settings get() {
        return current.get();
    }

    @RestController
    @RequestMapping("/admin/counter")
    static class Admin {
        private final CounterSettings holder;

        Admin(CounterSettings holder) {
            this.holder = holder;
        }

        @GetMapping
        public Settings get() {
            return holder.get();
        }

        @PutMapping
        public Settings put(@RequestBody Settings next) {
            holder.current.set(next);
            return next;
        }
    }
}
