package com.polls.gateway.resilience;

import com.polls.api.ApiException;
import com.polls.api.ErrorCode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ResilienceTest {
    private static ResilienceSettings settings(boolean cb, boolean bh, int voteBh, boolean budget) {
        return new ResilienceSettings(cb, bh, voteBh, 32, budget, 0.1, false, 5, 10, false, 0);
    }

    private static GatewaySettings gw(int attempts) {
        return new GatewaySettings("grpc", 1000, 0, attempts, 0, 0, false, false);
    }

    @Test
    void retryBudgetDrainsAndRefillsAtTenPercent() {
        RetryBudget b = new RetryBudget(new SimpleMeterRegistry());
        int allowed = 0;
        while (b.tryRetry()) allowed++;
        assertEquals(20, allowed, "starts with a full bucket of 20 retries");
        for (int i = 0; i < 9; i++) b.onSuccess(0.1);
        assertFalse(b.tryRetry(), "9 successes buy 0.9 retries: not yet");
        b.onSuccess(0.1);
        assertTrue(b.tryRetry(), "10 successes buy one retry");
    }

    @Test
    void breakerOpensAfterHalfOfCallsFailAndThenFailsFast() {
        Guards g = new Guards(new SimpleMeterRegistry(), 60_000);
        ResilienceSettings s = settings(true, false, 64, false);
        g.resize(s);
        AtomicInteger backendCalls = new AtomicInteger();
        for (int i = 0; i < 100; i++) {   // minimum number of calls in the 10 s window
            assertThrows(ApiException.class, () -> g.run("vote", s, () -> {
                backendCalls.incrementAndGet();
                throw new ApiException(ErrorCode.UNAVAILABLE, "down");
            }));
        }
        RejectedException r = assertThrows(RejectedException.class,
                () -> g.run("vote", s, () -> {
                    backendCalls.incrementAndGet();
                    return "x";
                }));
        assertEquals("circuit_open", r.reason());
        assertEquals(100, backendCalls.get(), "open breaker: the backend is not called any more");
        assertEquals("x", g.run("poll", s, () -> "x"), "the poll breaker is independent");
    }

    @Test
    void shortStallDoesNotOpenTheBreaker() {
        // the case that broke the first version (50-call window): 150 healthy calls, then a stall
        // in which 40 calls in a row time out. 40 / 190 = 21 % failures < 50 %: stays closed.
        Guards g = new Guards(new SimpleMeterRegistry(), 60_000);
        ResilienceSettings s = settings(true, false, 64, false);
        g.resize(s);
        for (int i = 0; i < 150; i++) g.run("vote", s, () -> "ok");
        for (int i = 0; i < 40; i++) {
            assertThrows(ApiException.class, () -> g.run("vote", s, () -> {
                throw new ApiException(ErrorCode.DEADLINE_EXCEEDED, "stall");
            }));
        }
        assertEquals("ok", g.run("vote", s, () -> "ok"));
        assertEquals(io.github.resilience4j.circuitbreaker.CircuitBreaker.State.CLOSED, g.state("vote"));
    }

    @Test
    void clientErrorsDoNotOpenTheBreaker() {
        Guards g = new Guards(new SimpleMeterRegistry(), 60_000);
        ResilienceSettings s = settings(true, false, 64, false);
        g.resize(s);
        for (int i = 0; i < 50; i++) {
            assertThrows(ApiException.class, () -> g.run("vote", s, () -> {
                throw new ApiException(ErrorCode.ALREADY_EXISTS, "409 is a correct answer");
            }));
        }
        assertEquals("ok", g.run("vote", s, () -> "ok"));
    }

    @Test
    void bulkheadRejectsBeyondItsLimitWithoutWaiting() throws Exception {
        Guards g = new Guards(new SimpleMeterRegistry(), 5_000);
        ResilienceSettings s = settings(false, true, 2, false);
        g.resize(s);
        CountDownLatch inside = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        Runnable slow = () -> g.run("vote", s, () -> {
            inside.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return null;
        });
        Thread t1 = Thread.ofVirtual().start(slow);
        Thread t2 = Thread.ofVirtual().start(slow);
        inside.await();
        RejectedException r = assertThrows(RejectedException.class, () -> g.run("vote", s, () -> "x"));
        assertEquals("bulkhead_full", r.reason());
        assertEquals("x", g.run("poll", s, () -> "x"), "poll has its own compartment");
        release.countDown();
        t1.join();
        t2.join();
        assertEquals("x", g.run("vote", s, () -> "x"), "permits are returned");
    }

    @Test
    void callerNeverRetriesARejection() {
        var metrics = new SimpleMeterRegistry();
        Guards g = new Guards(metrics, 5_000);
        ResilienceSettings s = settings(false, true, 1, false);
        ResilientCaller caller = new ResilientCaller(new SettingsHolder(gw(3)), new ResilienceHolder(s, g),
                g, new RetryBudget(metrics), metrics);
        AtomicInteger attempts = new AtomicInteger();
        assertThrows(RejectedException.class, () -> caller.call("vote", "cast_vote", t -> {
            attempts.incrementAndGet();
            throw new RejectedException(ErrorCode.UNAVAILABLE, "circuit_open", "open");
        }));
        assertEquals(1, attempts.get());
    }

    @Test
    void callerStopsRetryingWhenBudgetIsEmpty() {
        var metrics = new SimpleMeterRegistry();
        Guards g = new Guards(metrics, 5_000);
        ResilienceSettings s = settings(false, false, 64, true);
        RetryBudget budget = new RetryBudget(metrics);
        while (budget.tryRetry()) {
            // drain
        }
        ResilientCaller caller = new ResilientCaller(new SettingsHolder(gw(3)), new ResilienceHolder(s, g),
                g, budget, metrics);
        AtomicInteger attempts = new AtomicInteger();
        assertThrows(ApiException.class, () -> caller.call("vote", "cast_vote", t -> {
            attempts.incrementAndGet();
            throw new ApiException(ErrorCode.UNAVAILABLE, "down");
        }));
        assertEquals(1, attempts.get(), "no budget -> no retry, 1 attempt instead of 3");
    }
}
