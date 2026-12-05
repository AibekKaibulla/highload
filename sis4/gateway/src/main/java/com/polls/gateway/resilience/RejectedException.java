package com.polls.gateway.resilience;

import com.polls.api.ApiException;
import com.polls.api.ErrorCode;

/**
 * Rejected by the gateway itself (breaker open, bulkhead full, load shed, rate limited).
 * Never retried: the next attempt would be rejected the same way, and retrying a rejected
 * call is exactly the amplification these patterns exist to stop.
 */
public class RejectedException extends ApiException {
    private final String reason;

    public RejectedException(ErrorCode code, String reason, String message) {
        super(code, message);
        this.reason = reason;
    }

    public String reason() {
        return reason;
    }
}
