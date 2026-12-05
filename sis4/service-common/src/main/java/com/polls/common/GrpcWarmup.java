package com.polls.common;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

/** A plaintext channel to this pod's own gRPC server, for warm-up tasks (see Warmup). */
public final class GrpcWarmup {
    private GrpcWarmup() {
    }

    public static ManagedChannel selfChannel(int port) {
        return NettyChannelBuilder.forAddress("localhost", port).usePlaintext().build();
    }
}
