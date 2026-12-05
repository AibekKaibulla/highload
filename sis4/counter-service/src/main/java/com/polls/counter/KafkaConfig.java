package com.polls.counter;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.TimeUnit;

@Configuration
public class KafkaConfig {

    /**
     * "Poison message: N retries with backoff, then a dead letter topic and an alert" (Lecture 9).
     * 3 retries: 200 ms, 400 ms, 800 ms. The DLT keeps the original key, headers and the exception;
     * partition -1 lets the producer choose, so the DLT may have fewer partitions than the source.
     */
    @Bean
    CommonErrorHandler errorHandler(KafkaTemplate<String, String> template, MeterRegistry metrics,
                                    @Value("${app.topic:poll.votes.v1}") String topic) {
        Counter dlt = Counter.builder("counter.dlt.published").register(metrics);
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> {
                    dlt.increment();
                    return new TopicPartition(topic + ".dlt", -1);
                });
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(200);
        backOff.setMultiplier(2);
        return new DefaultErrorHandler(recoverer, backOff);
    }

    /** POST /admin/poison: publishes one unparseable event, for the DLT test. */
    @RestController
    static class PoisonController {
        private final KafkaTemplate<String, String> template;
        private final String topic;

        PoisonController(KafkaTemplate<String, String> template, @Value("${app.topic:poll.votes.v1}") String topic) {
            this.template = template;
            this.topic = topic;
        }

        @PostMapping("/admin/poison")
        public ResponseEntity<Map<String, Object>> poison() throws Exception {
            var r = template.send(topic, "1", "{this is not json").get(10, TimeUnit.SECONDS);
            return ResponseEntity.ok(Map.of("topic", topic, "partition", r.getRecordMetadata().partition(),
                    "offset", r.getRecordMetadata().offset()));
        }
    }
}
