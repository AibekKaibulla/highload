package com.polls.counter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/** VoteCast event, written by vote-service into the outbox in the same transaction as the vote. */
public record VoteEvent(String eventId, long pollId, long optionId, long userId, long createdAtMs) {

    /** A payload that can never be processed (bad JSON, missing fields) is a poison message. */
    public static class PoisonException extends RuntimeException {
        public PoisonException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    static VoteEvent parse(ObjectMapper json, String payload) {
        try {
            JsonNode n = json.readTree(payload);
            VoteEvent e = new VoteEvent(n.path("event_id").asText(null), n.path("poll_id").asLong(),
                    n.path("option_id").asLong(), n.path("user_id").asLong(), n.path("created_at_ms").asLong());
            if (e.eventId() == null || e.eventId().isBlank() || e.pollId() <= 0 || e.optionId() <= 0) {
                throw new IllegalArgumentException("missing event_id, poll_id or option_id");
            }
            return e;
        } catch (Exception ex) {
            throw new PoisonException("cannot parse VoteCast: " + ex.getMessage(), ex);
        }
    }
}
