package com.polls.common.cache;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** GET/PUT /admin/cache, e.g. {"mode":"redis","l1_ttl_ms":1000,"coalesce":false}. */
@RestController
@RequestMapping("/admin/cache")
public class CacheAdminController {
    private final CacheSettingsHolder holder;
    private final org.springframework.beans.factory.ObjectProvider<L1Cache> l1Caches;

    public CacheAdminController(CacheSettingsHolder holder,
                                org.springframework.beans.factory.ObjectProvider<L1Cache> l1Caches) {
        this.holder = holder;
        this.l1Caches = l1Caches;
    }

    @GetMapping
    public CacheSettings get() {
        return holder.get();
    }

    /** Switching layout also empties L1, so every stage starts cold in the JVM. */
    @PutMapping
    public CacheSettings put(@RequestBody CacheSettings next) {
        holder.set(next);
        l1Caches.forEach(L1Cache::clear);
        return next;
    }
}
