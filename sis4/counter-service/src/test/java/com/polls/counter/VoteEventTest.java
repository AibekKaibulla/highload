package com.polls.counter;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class VoteEventTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void parsesTheOutboxPayload() {
        VoteEvent e = VoteEvent.parse(json,
                "{\"event_id\":\"a\",\"poll_id\":7,\"option_id\":13,\"user_id\":5,\"created_at_ms\":1700000000000}");
        assertEquals(new VoteEvent("a", 7, 13, 5, 1700000000000L), e);
    }

    @Test
    void brokenOrIncompletePayloadIsPoison() {
        assertThrows(VoteEvent.PoisonException.class, () -> VoteEvent.parse(json, "{this is not json"));
        assertThrows(VoteEvent.PoisonException.class, () -> VoteEvent.parse(json, "{\"poll_id\":7,\"option_id\":1}"));
    }
}
