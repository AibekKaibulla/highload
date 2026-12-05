package com.polls.gateway.web;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.polls.api.ApiException;
import com.polls.api.ErrorCode;
import com.polls.api.Headers;
import com.polls.api.dto.Dtos.CastVoteResult;
import com.polls.api.dto.Dtos.CreatePollBody;
import com.polls.api.dto.Dtos.CreatePollResult;
import com.polls.api.dto.Dtos.PollDto;
import com.polls.api.dto.Dtos.PollListDto;
import com.polls.api.dto.Dtos.ResultsDto;
import com.polls.api.dto.Dtos.VoteBody;
import com.polls.gateway.auth.Auth;
import com.polls.gateway.backend.BackendRouter;
import com.polls.gateway.resilience.ResilienceHolder;
import com.polls.gateway.resilience.ResilientCaller;
import com.polls.gateway.resilience.VoteRateLimiter;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.time.Duration;
import java.util.UUID;
import java.util.function.Supplier;

/** Public REST/JSON API (the edge: we don't own the clients, so no gRPC here). */
@RestController
@RequestMapping("/v1/polls")
public class PublicController {
    /** Results may be 1 s old (SIS1 budget); a CDN/proxy may serve 2 s more while it revalidates. */
    private static final CacheControl RESULTS_CACHE = CacheControl.maxAge(Duration.ofSeconds(1))
            .cachePublic().staleWhileRevalidate(Duration.ofSeconds(2));
    /** A poll never changes after creation: browsers 60 s, shared caches/CDN 10 min. */
    private static final CacheControl POLL_CACHE = CacheControl.maxAge(Duration.ofSeconds(60))
            .cachePublic().sMaxAge(Duration.ofMinutes(10));

    private final Auth auth;
    private final BackendRouter backends;
    private final ResilientCaller caller;
    private final ResilienceHolder resilience;
    private final VoteRateLimiter rateLimiter;
    private final MeterRegistry metrics;
    /**
     * Graceful degradation: last good answer per poll, used only when the backend is unavailable
     * (breaker open, timeouts). 10k entries x ~0.3 KB = ~3 MB per gateway pod.
     */
    private final Cache<Long, ResultsDto> lastResults = Caffeine.newBuilder().maximumSize(10_000)
            .expireAfterWrite(Duration.ofMinutes(5)).build();
    private final Cache<Long, PollDto> lastPolls = Caffeine.newBuilder().maximumSize(10_000)
            .expireAfterWrite(Duration.ofMinutes(30)).build();

    public PublicController(Auth auth, BackendRouter backends, ResilientCaller caller, ResilienceHolder resilience,
                            VoteRateLimiter rateLimiter, MeterRegistry metrics) {
        this.auth = auth;
        this.backends = backends;
        this.caller = caller;
        this.resilience = resilience;
        this.rateLimiter = rateLimiter;
        this.metrics = metrics;
    }

    @PostMapping
    public ResponseEntity<PollDto> create(HttpServletRequest request,
                                          @RequestHeader(value = Headers.IDEMPOTENCY_KEY, required = false) String key,
                                          @RequestBody CreatePollBody body) {
        long userId = auth.userId(request);
        if (key == null || key.isBlank()) {
            throw new ApiException(ErrorCode.INVALID_ARGUMENT, "Idempotency-Key header is required");
        }
        try {
            UUID.fromString(key);
        } catch (IllegalArgumentException e) {
            throw new ApiException(ErrorCode.INVALID_ARGUMENT, "Idempotency-Key must be a UUID");
        }
        var backend = backends.polls();
        CreatePollResult r = caller.call("poll", "create_poll", t -> backend.create(userId, body, key, t));
        return ResponseEntity.created(URI.create("/v1/polls/" + r.poll().pollId()))
                .header(Headers.REPLAYED, String.valueOf(r.replayed()))
                .body(r.poll());
    }

    @GetMapping("/{pollId}")
    public ResponseEntity<PollDto> get(@PathVariable long pollId) {
        var backend = backends.polls();
        return withFallback("get_poll", pollId, lastPolls,
                () -> caller.call("poll", "get_poll", t -> backend.get(pollId, t)), POLL_CACHE);
    }

    @GetMapping
    public PollListDto list(@RequestParam(name = "after_id", defaultValue = "0") long afterId,
                            @RequestParam(defaultValue = "100") int limit) {
        var backend = backends.polls();
        return caller.call("poll", "list_polls", t -> backend.list(afterId, limit, t));
    }

    @PostMapping("/{pollId}/votes")
    public ResponseEntity<CastVoteResult> vote(HttpServletRequest request, @PathVariable long pollId,
                                               @RequestBody VoteBody body) {
        long userId = auth.userId(request);
        if (body == null || body.optionId() == null) {
            throw new ApiException(ErrorCode.INVALID_ARGUMENT, "option_id is required");
        }
        rateLimiter.check(userId, resilience.get());
        var backend = backends.votes();
        CastVoteResult r = caller.call("vote", "cast_vote", t -> backend.cast(pollId, userId, body.optionId(), t));
        // 201 = new vote, 200 = the same vote again (retry), 409 = other option (thrown as ALREADY_EXISTS)
        HttpStatus status = "CREATED".equals(r.status()) ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(r);
    }

    @GetMapping("/{pollId}/results")
    public ResponseEntity<ResultsDto> results(@PathVariable long pollId) {
        var backend = backends.votes();
        return withFallback("get_results", pollId, lastResults,
                () -> caller.call("vote", "get_results", t -> backend.results(pollId, t)), RESULTS_CACHE);
    }

    private <T> ResponseEntity<T> withFallback(String method, long pollId, Cache<Long, T> last, Supplier<T> call,
                                               CacheControl cacheControl) {
        boolean fallback = resilience.get().staleFallback();
        try {
            T value = call.get();
            if (fallback) last.put(pollId, value);
            return ResponseEntity.ok().cacheControl(cacheControl).body(value);
        } catch (ApiException e) {
            boolean unavailable = e.code() == ErrorCode.UNAVAILABLE || e.code() == ErrorCode.DEADLINE_EXCEEDED
                    || e.code() == ErrorCode.INTERNAL;
            T stale = fallback && unavailable ? last.getIfPresent(pollId) : null;
            if (stale == null) throw e;
            Counter.builder("gateway.degraded").tag("method", method).tag("cause", e.code().name())
                    .register(metrics).increment();
            // Degraded, but an answer: never cache it downstream, and say so.
            return ResponseEntity.ok().cacheControl(CacheControl.noStore()).header("X-Degraded", "stale").body(stale);
        }
    }
}
