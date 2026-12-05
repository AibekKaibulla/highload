package com.polls.vote;

import com.polls.api.diag.Warmup;
import com.polls.api.proto.GetResultsRequest;
import com.polls.api.proto.VoteServiceGrpc;
import com.polls.common.GrpcWarmup;
import io.grpc.ManagedChannel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

/** Warm-up: GetResults over this pod's own gRPC server (Netty, protobuf, cache, JDBC on misses). */
@Configuration
public class VoteWarmup {
    @Bean(destroyMethod = "shutdownNow")
    ManagedChannel warmupChannel(@Value("${grpc.port:9090}") int port) {
        return GrpcWarmup.selfChannel(port);
    }

    @Bean
    Warmup.Task resultsWarmup(ManagedChannel warmupChannel) {
        VoteServiceGrpc.VoteServiceBlockingStub stub = VoteServiceGrpc.newBlockingStub(warmupChannel);
        // seeded polls 1..2000: a mix of L1 hits, Redis hits and DB loads
        return i -> stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                .getResults(GetResultsRequest.newBuilder().setPollId(1 + i % 2000).build());
    }
}
