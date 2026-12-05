package com.polls.vote;

/**
 * counterMode  outbox     -> vote + VoteCast event commit in ONE transaction; counter-service applies it
 *              dual-write -> SIS3 behaviour: commit, then HINCRBY from here (a crash in between loses it)
 * reconciler   periodic recount of active polls (backstop). Turned off in the crash tests, otherwise
 *              it would silently repair the very errors the tests are counting.
 */
public record VoteSettings(String counterMode, boolean reconciler) {
    public VoteSettings {
        if (!"outbox".equals(counterMode) && !"dual-write".equals(counterMode)) {
            throw new IllegalArgumentException("counter_mode must be outbox or dual-write");
        }
    }

    public boolean outbox() {
        return "outbox".equals(counterMode);
    }
}
