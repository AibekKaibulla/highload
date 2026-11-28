package com.polls.common.db;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Runtime toggles for SIS #3 DB routing experiments (replica routing, lag threshold, RYW window).
 */
@RestController
@RequestMapping("/admin/db-routing")
public class DbAdminController {
    private final DbRoutingProperties props;
    private final ReplicaLagMonitor lagMonitor;

    public DbAdminController(DbRoutingProperties props, ReplicaLagMonitor lagMonitor) {
        this.props = props;
        this.lagMonitor = lagMonitor;
    }

    public record DbRoutingStatus(boolean replicaEnabled, long maxLagMs, boolean rywEnabled,
                                  long rywWindowMs, boolean replicaHealthy, long currentLagMs) {
    }

    public record DbRoutingUpdate(Boolean replicaEnabled, Long maxLagMs, Boolean rywEnabled, Long rywWindowMs) {
    }

    @GetMapping
    public DbRoutingStatus status() {
        return new DbRoutingStatus(
                props.isReplicaEnabled(),
                props.getMaxLagMs(),
                props.isRywEnabled(),
                props.getRywWindowMs(),
                lagMonitor.isHealthyForReads(),
                lagMonitor.currentLagMs());
    }

    @PutMapping
    public DbRoutingStatus update(@RequestBody DbRoutingUpdate body) {
        if (body.replicaEnabled() != null) props.setReplicaEnabled(body.replicaEnabled());
        if (body.maxLagMs() != null) props.setMaxLagMs(body.maxLagMs());
        if (body.rywEnabled() != null) props.setRywEnabled(body.rywEnabled());
        if (body.rywWindowMs() != null) props.setRywWindowMs(body.rywWindowMs());
        lagMonitor.poll();
        return status();
    }
}
