package com.polls.common.cache;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/** TTL with +-10 % jitter (Lecture 5): keys written together must not expire together (avalanche). */
public final class Ttl {
    private Ttl() {
    }

    public static Duration jitter(Duration base) {
        double factor = 0.9 + 0.2 * ThreadLocalRandom.current().nextDouble();
        return Duration.ofMillis(Math.max(1, (long) (base.toMillis() * factor)));
    }
}
