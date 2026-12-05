package com.polls.poll;

import com.polls.api.diag.Warmup;
import com.polls.api.proto.GetPollRequest;
import com.polls.api.proto.PollServiceGrpc;
import com.polls.common.GrpcWarmup;
import io.grpc.ManagedChannel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

/** Warm-up: GetPoll over this pod's own gRPC server (see Warmup). */
@Configuration
public class PollWarmup {
    @Bean(destroyMethod = "shutdownNow")
    ManagedChannel warmupChannel(@Value("${grpc.port:9090}") int port) {
        return GrpcWarmup.selfChannel(port);
    }

    @Bean
    Warmup.Task pollWarmupTask(ManagedChannel warmupChannel) {
        PollServiceGrpc.PollServiceBlockingStub stub = PollServiceGrpc.newBlockingStub(warmupChannel);
        return i -> stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                .getPoll(GetPollRequest.newBuilder().setPollId(1 + i % 2000).build());
    }
}
