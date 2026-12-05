package com.polls.common.cache;

/** Marker for in-process caches that must be emptied when the cache layout changes. */
public interface L1Cache {
    void clear();
}
