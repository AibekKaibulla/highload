package com.polls.api.diag;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * JIT warm-up before the pod is marked Ready (SIS4, E4).
 *
 * A fresh JVM runs our hot paths in the interpreter / C1 for its first ~10k calls and burns
 * 0.5-1.5 cores in the JIT compiler threads. Measured on the kind node: first calls on a new pod
 * took 250-680 ms (warm: ~5 ms), so with a 100-250 ms gateway deadline a pod that receives traffic
 * the moment Spring starts fails its first requests and trips the circuit breaker.
 * Worse, that JIT CPU (150-500 % of a 300m request) made the HPA add *more* cold pods.
 *
 * So readiness stays OUT_OF_SERVICE while the pod sends itself real requests for a few seconds.
 * The HPA ignores the CPU of not-ready pods during their initialization period, which also
 * breaks the feedback loop. Cost: the pod becomes Ready `seconds` later.
 */
public final class Warmup {
    public interface Task {
        void call(int i) throws Exception;
    }

    private volatile boolean done;
    private final AtomicLong calls = new AtomicLong();
    private final AtomicLong errors = new AtomicLong();

    public boolean done() {
        return done;
    }

    public long calls() {
        return calls.get();
    }

    public long errors() {
        return errors.get();
    }

    /** Runs the tasks round-robin on `threads` virtual threads for `duration`, then marks done. */
    public void start(List<Task> tasks, Duration duration, int threads) {
        if (tasks.isEmpty() || duration.isZero() || duration.isNegative()) {
            done = true;
            return;
        }
        Thread.ofPlatform().daemon().name("warmup").start(() -> {
            long end = System.nanoTime() + duration.toNanos();
            AtomicInteger seq = new AtomicInteger();
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                workers.add(Thread.ofVirtual().start(() -> {
                    while (System.nanoTime() < end) {
                        int i = seq.getAndIncrement();
                        try {
                            tasks.get(i % tasks.size()).call(i);
                        } catch (Exception e) {
                            errors.incrementAndGet();   // warm-up must never block readiness forever
                        }
                        calls.incrementAndGet();
                    }
                }));
            }
            for (Thread w : workers) {
                try {
                    w.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            done = true;
            System.out.printf("warm-up done: %d calls, %d errors in %d s%n", calls.get(), errors.get(),
                    duration.toSeconds());
        });
    }
}
