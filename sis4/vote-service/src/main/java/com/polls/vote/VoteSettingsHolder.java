package com.polls.vote;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.atomic.AtomicReference;

@Component
public class VoteSettingsHolder {
    private final AtomicReference<VoteSettings> current;

    public VoteSettingsHolder(@Value("${app.votes.counter-mode:outbox}") String mode,
                              @Value("${reconciler.enabled:true}") boolean reconciler) {
        this.current = new AtomicReference<>(new VoteSettings(mode, reconciler));
    }

    public VoteSettings get() {
        return current.get();
    }

    public void set(VoteSettings s) {
        current.set(s);
    }

    /** GET/PUT /admin/votes, e.g. {"counter_mode":"dual-write","reconciler":false}. */
    @RestController
    @RequestMapping("/admin/votes")
    static class Admin {
        private final VoteSettingsHolder holder;

        Admin(VoteSettingsHolder holder) {
            this.holder = holder;
        }

        @GetMapping
        public VoteSettings get() {
            return holder.get();
        }

        @PutMapping
        public VoteSettings put(@RequestBody VoteSettings next) {
            holder.set(next);
            return next;
        }
    }
}
