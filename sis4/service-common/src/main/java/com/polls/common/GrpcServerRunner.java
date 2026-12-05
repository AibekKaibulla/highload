package com.polls.common;

import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Starts a gRPC (HTTP/2) server with every gRPC service bean in the app.
 * Handlers block on JDBC, so each call runs on a virtual thread: thousands of
 * in-flight calls cost almost nothing, and the real limit is the DB pool (Little's Law).
 */
@Component
public class GrpcServerRunner implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(GrpcServerRunner.class);

    private final List<BindableService> services;
    private final int port;
    private final long maxConnectionAgeMs;
    private ExecutorService executor;
    private Server server;

    public GrpcServerRunner(List<BindableService> services, @Value("${grpc.port:9090}") int port,
                            @Value("${grpc.max-connection-age-ms:0}") long maxConnectionAgeMs) {
        this.services = services;
        this.port = port;
        this.maxConnectionAgeMs = maxConnectionAgeMs;
    }

    @Override
    public void start() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
        NettyServerBuilder builder = NettyServerBuilder.forPort(port).executor(executor);
        if (maxConnectionAgeMs > 0) {
            // HTTP/2 connections are long-lived, so the client-side round_robin only sees the pods
            // that existed when it connected. GOAWAY after ~30 s (+-10 % jitter added by gRPC) makes
            // the client reconnect and re-resolve DNS; the grace period lets in-flight calls finish.
            builder.maxConnectionAge(maxConnectionAgeMs, TimeUnit.MILLISECONDS)
                    .maxConnectionAgeGrace(5, TimeUnit.SECONDS);
        }
        services.forEach(builder::addService);
        try {
            server = builder.build().start();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot start gRPC server on port " + port, e);
        }
        log.info("gRPC server listening on {} with {} service(s), max connection age {} ms",
                port, services.size(), maxConnectionAgeMs);
    }

    @Override
    public void stop() {
        if (server != null) {
            // Graceful: refuse new calls, let in-flight ones finish (within the pod's grace period).
            server.shutdown();
            try {
                if (!server.awaitTermination(10, TimeUnit.SECONDS)) server.shutdownNow();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            executor.shutdown();
        }
    }

    @Override
    public boolean isRunning() {
        return server != null && !server.isShutdown();
    }
}
