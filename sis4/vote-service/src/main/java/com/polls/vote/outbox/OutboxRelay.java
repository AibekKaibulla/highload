package com.polls.vote.outbox;

import com.polls.common.Chaos;
import com.polls.common.db.DbRouteContext;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Polling publisher for the transactional outbox (Lecture 9).
 *
 *   BEGIN
 *     DELETE ... WHERE id IN (SELECT id ... FOR UPDATE SKIP LOCKED LIMIT 500) RETURNING *
 *     send every row to Kafka, wait for all acks (acks=all)
 *   COMMIT                -> rows are gone only after Kafka has them
 *   any error -> ROLLBACK -> rows come back and are sent again (at least once)
 *
 * A crash after the acks but before COMMIT re-sends the batch: duplicates on the topic, which
 * counter-service drops by event_id. SKIP LOCKED lets every vote-service replica run a relay:
 * they take disjoint batches instead of waiting on each other's row locks.
 * DELETE instead of "UPDATE sent_at": the table stays tiny, so the SELECT stays an index scan.
 */
@Component
@ConditionalOnProperty(name = "app.outbox.relay-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private record Row(long id, String eventId, String key, String payload) {
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;
    private final Chaos chaos;
    private final String topic;
    private final int batchSize;
    private final long sendTimeoutMs;
    private final Counter published;
    private final Counter failures;
    private final Timer batchTimer;
    private final AtomicLong depth = new AtomicLong();
    private final AtomicLong oldestAgeMs = new AtomicLong();
    private int consecutiveFailures;
    private long pausedUntilNanos;

    public OutboxRelay(JdbcTemplate jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka, Chaos chaos,
                       MeterRegistry metrics,
                       @Value("${app.outbox.topic:poll.votes.v1}") String topic,
                       @Value("${app.outbox.batch-size:500}") int batchSize,
                       @Value("${app.outbox.send-timeout-ms:10000}") long sendTimeoutMs) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
        this.chaos = chaos;
        this.topic = topic;
        this.batchSize = batchSize;
        this.sendTimeoutMs = sendTimeoutMs;
        this.published = Counter.builder("outbox.published").register(metrics);
        this.failures = Counter.builder("outbox.publish.failures").register(metrics);
        this.batchTimer = Timer.builder("outbox.batch").description("DELETE + send + wait acks + COMMIT")
                .publishPercentileHistogram().register(metrics);
        Gauge.builder("outbox.depth", depth, AtomicLong::get).description("rows waiting in the outbox").register(metrics);
        Gauge.builder("outbox.oldest.age.ms", oldestAgeMs, AtomicLong::get).register(metrics);
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-ms:50}", initialDelay = 5_000)
    public void tick() {
        if (System.nanoTime() < pausedUntilNanos) return;
        try {
            int n;
            do {
                n = relayBatch();
            } while (n == batchSize); // backlog: drain without waiting for the next tick
            consecutiveFailures = 0;
        } catch (RuntimeException e) {
            failures.increment();
            consecutiveFailures++;
            // Kafka down: back off (0.2, 0.4 ... 5 s) instead of hammering it; votes keep landing in the outbox.
            long backoffMs = Math.min(5_000, 100L << Math.min(consecutiveFailures, 6));
            pausedUntilNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(backoffMs);
            log.warn("Outbox relay failed ({} in a row), retry in {} ms: {}", consecutiveFailures, backoffMs,
                    e.getMessage());
        }
    }

    int relayBatch() {
        long start = System.nanoTime();
        try (var ignored = DbRouteContext.usePrimary()) {
            Integer sent = tx.execute(status -> {
                List<Row> rows = new ArrayList<>(jdbc.query(
                        "DELETE FROM outbox WHERE id IN ("
                                + "  SELECT id FROM outbox ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED) "
                                + "RETURNING id, event_id::text, aggregate_id, payload::text",
                        (rs, i) -> new Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4)),
                        batchSize));
                if (rows.isEmpty()) return 0;
                rows.sort(Comparator.comparingLong(Row::id));

                List<CompletableFuture<SendResult<String, String>>> acks = new ArrayList<>(rows.size());
                for (Row r : rows) {
                    ProducerRecord<String, String> record = new ProducerRecord<>(topic, r.key(), r.payload());
                    record.headers().add("event_id", r.eventId().getBytes(StandardCharsets.UTF_8));
                    acks.add(kafka.send(record));
                }
                kafka.flush(); // don't wait linger.ms for the tail of the batch
                try {
                    // The callback that is never ignored: any failed ack fails the whole batch -> ROLLBACK.
                    CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))
                            .get(sendTimeoutMs, TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException("Kafka did not ack the batch: " + rootMessage(e), e);
                }
                chaos.crashPoint("relay_after_send");
                return rows.size();
            });
            int n = sent == null ? 0 : sent;
            if (n > 0) {
                published.increment(n);
                batchTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
            return n;
        }
    }

    /** Outbox depth and age of the oldest row: the publish lag in seconds, for alerts. */
    @Scheduled(fixedDelay = 2_000, initialDelay = 5_000)
    public void sampleDepth() {
        try (var ignored = DbRouteContext.usePrimary()) {
            jdbc.query("SELECT count(*), COALESCE((extract(epoch FROM now() - min(created_at)) * 1000)::bigint, 0) "
                    + "FROM outbox", rs -> {
                depth.set(rs.getLong(1));
                oldestAgeMs.set(rs.getLong(2));
            });
        } catch (RuntimeException e) {
            log.debug("outbox depth sample failed: {}", e.getMessage());
        }
    }

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null) t = t.getCause();
        return t.getClass().getSimpleName() + ": " + t.getMessage();
    }
}
