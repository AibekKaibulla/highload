package com.polls.vote.outbox;

import com.polls.common.Chaos;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class OutboxRelayTest {

    @SuppressWarnings("unchecked")
    private OutboxRelay relay(KafkaTemplate<String, String> kafka, boolean[] committed) {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        // Two outbox rows, returned out of id order (DELETE ... RETURNING has no guaranteed order).
        when(jdbc.query(startsWith("DELETE FROM outbox"), any(RowMapper.class), anyInt()))
                .thenAnswer(inv -> List.of(newRow(2, "e2"), newRow(1, "e1")));
        TransactionTemplate tx = mock(TransactionTemplate.class);
        when(tx.execute(any())).thenAnswer(inv -> {
            TransactionCallback<Object> cb = inv.getArgument(0);
            Object r = cb.doInTransaction(null); // an exception here = ROLLBACK
            committed[0] = true;
            return r;
        });
        return new OutboxRelay(jdbc, tx, kafka, new Chaos(new SimpleMeterRegistry()), new SimpleMeterRegistry(),
                "poll.votes.v1", 500, 1_000);
    }

    private static Object newRow(long id, String eventId) {
        try {
            var ctor = Class.forName("com.polls.vote.outbox.OutboxRelay$Row").getDeclaredConstructors()[0];
            ctor.setAccessible(true);
            return ctor.newInstance(id, eventId, "42", "{\"event_id\":\"" + eventId + "\"}");
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedAckRollsBackTheBatch() {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("NOT_ENOUGH_REPLICAS")));
        boolean[] committed = {false};
        OutboxRelay relay = relay(kafka, committed);
        assertThrows(IllegalStateException.class, relay::relayBatch);
        assertFalse(committed[0], "one missing ack -> the DELETE is rolled back, rows are sent again later");
    }

    @Test
    @SuppressWarnings("unchecked")
    void allAcksCommitAndSendInIdOrderWithEventIdHeader() {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        boolean[] committed = {false};
        assertEquals(2, relay(kafka, committed).relayBatch());
        assertTrue(committed[0]);
        var captor = org.mockito.ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka, times(2)).send(captor.capture());
        ProducerRecord<String, String> first = captor.getAllValues().get(0);
        assertEquals("42", first.key(), "key = poll_id");
        assertEquals("e1", new String(first.headers().lastHeader("event_id").value()));
    }
}
