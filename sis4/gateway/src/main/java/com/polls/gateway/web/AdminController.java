package com.polls.gateway.web;

import com.polls.api.ApiException;
import com.polls.api.ErrorCode;
import com.polls.gateway.auth.Auth;
import com.polls.gateway.resilience.GatewaySettings;
import com.polls.gateway.resilience.Guards;
import com.polls.gateway.resilience.ResilienceHolder;
import com.polls.gateway.resilience.ResilienceSettings;
import com.polls.gateway.resilience.SettingsHolder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Dev/experiment endpoints. Enabled only with auth.dev-endpoints=true (never in production).
 *  GET  /admin/settings          current protocol, deadline and retry policy
 *  PUT  /admin/settings          replace them (switch grpc/rest, change deadline...) without restart
 *  GET  /dev/token?user_id=1     a test JWT
 *  GET/PUT /admin/resilience     SIS4 switches (breaker, bulkhead, retry budget, rate limit, ...)
 *  GET  /admin/breakers          current circuit breaker states
 * Never routed by the ingress (only /v1/** is public); reached inside the cluster.
 */
@RestController
@ConditionalOnProperty(name = "auth.dev-endpoints", havingValue = "true")
public class AdminController {
    private final SettingsHolder settings;
    private final ResilienceHolder resilience;
    private final Guards guards;
    private final Auth auth;

    public AdminController(SettingsHolder settings, ResilienceHolder resilience, Guards guards, Auth auth) {
        this.settings = settings;
        this.resilience = resilience;
        this.guards = guards;
        this.auth = auth;
    }

    @GetMapping("/admin/resilience")
    public ResilienceSettings getResilience() {
        return resilience.get();
    }

    @PutMapping("/admin/resilience")
    public ResilienceSettings putResilience(@RequestBody ResilienceSettings next) {
        resilience.set(next);
        return next;
    }

    @GetMapping("/admin/breakers")
    public Map<String, String> breakers() {
        return Map.of("poll", guards.state("poll").name(), "vote", guards.state("vote").name());
    }

    @GetMapping("/admin/settings")
    public GatewaySettings get() {
        return settings.get();
    }

    @PutMapping("/admin/settings")
    public GatewaySettings put(@RequestBody GatewaySettings next) {
        settings.set(next);
        return next;
    }

    @GetMapping("/dev/token")
    public Map<String, String> token(@RequestParam(name = "user_id") long userId) {
        if (userId <= 0) throw new ApiException(ErrorCode.INVALID_ARGUMENT, "user_id must be positive");
        return Map.of("token", auth.issue(userId, 24 * 3600));
    }
}
