package com.polls.common.db;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.db")
public class DbRoutingProperties {
    private boolean replicaEnabled = false;
    private long maxLagMs = 500;
    private boolean rywEnabled = true;
    private long rywWindowMs = 3000;
    private long lagPollIntervalMs = 1000;
    private String replicaDirectUrl = "";
    private String replicaUsername = "";
    private String replicaPassword = "";

    public boolean isReplicaEnabled() {
        return replicaEnabled;
    }

    public void setReplicaEnabled(boolean replicaEnabled) {
        this.replicaEnabled = replicaEnabled;
    }

    public long getMaxLagMs() {
        return maxLagMs;
    }

    public void setMaxLagMs(long maxLagMs) {
        this.maxLagMs = maxLagMs;
    }

    public boolean isRywEnabled() {
        return rywEnabled;
    }

    public void setRywEnabled(boolean rywEnabled) {
        this.rywEnabled = rywEnabled;
    }

    public long getRywWindowMs() {
        return rywWindowMs;
    }

    public void setRywWindowMs(long rywWindowMs) {
        this.rywWindowMs = rywWindowMs;
    }

    public long getLagPollIntervalMs() {
        return lagPollIntervalMs;
    }

    public void setLagPollIntervalMs(long lagPollIntervalMs) {
        this.lagPollIntervalMs = lagPollIntervalMs;
    }

    public String getReplicaDirectUrl() {
        return replicaDirectUrl;
    }

    public void setReplicaDirectUrl(String replicaDirectUrl) {
        this.replicaDirectUrl = replicaDirectUrl;
    }

    public String getReplicaUsername() {
        return replicaUsername;
    }

    public void setReplicaUsername(String replicaUsername) {
        this.replicaUsername = replicaUsername;
    }

    public String getReplicaPassword() {
        return replicaPassword;
    }

    public void setReplicaPassword(String replicaPassword) {
        this.replicaPassword = replicaPassword;
    }
}
