package com.polls.gateway.web;

import com.polls.api.diag.Warmup;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Warm-up: public GETs against this pod's own Tomcat (filters, Jackson, resilience guards,
 * gRPC client), served by backends that are already warm. Reads only: no votes are created.
 */
@Configuration
public class GatewayWarmup {
    @Bean
    Warmup.Task gatewayWarmupTask(@Value("${server.port:8080}") int port) {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
        return i -> {
            long poll = 1 + i % 2000;
            String path = (i % 3 == 0) ? "/v1/polls/" + poll : "/v1/polls/" + poll + "/results";
            http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                    .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.discarding());
        };
    }
}
