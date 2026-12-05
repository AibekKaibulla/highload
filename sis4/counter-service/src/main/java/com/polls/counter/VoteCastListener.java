package com.polls.counter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Batch listener. Offsets are committed by the container AFTER this method returns
 * (ack-mode BATCH, auto-commit off): process, then commit = at least once.
 * A crash between the two re-delivers the batch; the event_id dedupe makes that harmless.
 */
@Component
public class VoteCastListener {
    private static final Logger log = LoggerFactory.getLogger(VoteCastListener.class);
    /** Redis blips are retried here (consumer keeps its partitions, lag grows, alert fires). */
    private static final long REDIS_RETRY_BUDGET_MS = 30_000;

    private final CounterApplier applier;
    private final CounterSettings settings;
    private final ObjectMapper json;
    private final MeterRegistry metrics;
    private final Timer staleness;
    private final DistributionSummary batchSize;

    public VoteCastListener(CounterApplier applier, CounterSettings settings, ObjectMapper json, MeterRegistry metrics) {
        this.applier = applier;
        this.settings = settings;
        this.json = json;
        this.metrics = metrics;
        // Lag in seconds, not in messages (Lecture 9): commit of the vote -> counter visible in Redis.
        this.staleness = Timer.builder("counter.event.staleness")
                .description("now - created_at of the vote, measured when the +1 reaches Redis")
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofMinutes(5))
                .register(metrics);
        this.batchSize = DistributionSummary.builder("counter.batch.size").register(metrics);
    }

    @KafkaListener(topics = "${app.topic:poll.votes.v1}", id = "counter", idIsGroup = false)
    public void onBatch(List<ConsumerRecord<String, String>> records) {
        List<VoteEvent> events = new ArrayList<>(records.size());
        int poisonIndex = -1;
        RuntimeException poison = null;
        for (int i = 0; i < records.size(); i++) {
            try {
                events.add(VoteEvent.parse(json, records.get(i).value()));
            } catch (VoteEvent.PoisonException e) {
                poisonIndex = i;
                poison = e;
                break; // apply what came before it; the error handler commits up to it
            }
        }

        CounterSettings.Settings s = settings.get();
        if (!events.isEmpty()) {
            CounterApplier.Result r = applyWithRetry(events, s.dedupe());
            count("applied", r.applied());
            count("duplicate", r.duplicates());
            count("absent", r.absent());
            batchSize.record(events.size());
            long now = System.currentTimeMillis();
            for (VoteEvent e : events) {
                if (e.createdAtMs() > 0) staleness.record(Math.max(0, now - e.createdAtMs()), TimeUnit.MILLISECONDS);
            }
        }

        if (s.crashAfterApply() && !events.isEmpty()) {
            log.error("CHAOS: halting after applying {} events, before the offset commit", events.size());
            Runtime.getRuntime().halt(137);
        }

        if (poison != null) {
            count("poison", 1);
            // Tells the DefaultErrorHandler which record failed: earlier ones are committed,
            // this one is retried 3 times with backoff and then published to poll.votes.v1.dlt.
            throw new BatchListenerFailedException(poison.getMessage(), poison, records.get(poisonIndex));
        }
    }

    private CounterApplier.Result applyWithRetry(List<VoteEvent> events, boolean dedupe) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REDIS_RETRY_BUDGET_MS);
        long backoff = 100;
        while (true) {
            try {
                return applier.apply(events, dedupe);
            } catch (RuntimeException e) {
                if (System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(backoff) > deadline) throw e;
                count("redis_retry", 1);
                log.warn("Redis apply failed, retry in {} ms: {}", backoff, e.getMessage());
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
                backoff = Math.min(2_000, backoff * 2);
            }
        }
    }

    private void count(String result, long n) {
        if (n > 0) Counter.builder("counter.events").tag("result", result).register(metrics).increment(n);
    }
}
