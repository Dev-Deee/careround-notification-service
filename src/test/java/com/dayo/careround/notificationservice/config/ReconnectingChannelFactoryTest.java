package com.dayo.careround.notificationservice.config;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCalls;
import net.devh.boot.grpc.client.config.GrpcChannelsProperties;
import net.devh.boot.grpc.client.config.NegotiationType;
import net.devh.boot.grpc.client.interceptor.GlobalClientInterceptorRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.context.support.StaticApplicationContext;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

/** After a long outage calls work again at once, not when gRPC's own backoff (up to 2 minutes) runs out. */
class ReconnectingChannelFactoryTest {

    private static final MethodDescriptor.Marshaller<byte[]> BYTES = new MethodDescriptor.Marshaller<>() {
        public InputStream stream(byte[] value) { return new ByteArrayInputStream(value); }
        public byte[] parse(InputStream stream) { return new byte[0]; }
    };
    private static final MethodDescriptor<byte[], byte[]> METHOD = MethodDescriptor.<byte[], byte[]>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName("any/Method")
            .setRequestMarshaller(BYTES).setResponseMarshaller(BYTES).build();

    // UNIMPLEMENTED comes from a server that was reached; UNAVAILABLE means there was no connection.
    private static Status.Code call(Channel channel) {
        try {
            ClientCalls.blockingUnaryCall(channel, METHOD, CallOptions.DEFAULT.withDeadlineAfter(2, TimeUnit.SECONDS), new byte[0]);
            return Status.Code.OK;
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode();
        }
    }

    @Test
    void callsSucceedSoonAfterALongOutage() throws Exception {
        int port;
        try (ServerSocket free = new ServerSocket(0)) { port = free.getLocalPort(); }
        GrpcChannelsProperties properties = new GrpcChannelsProperties();
        properties.getChannel("other").setAddress(URI.create("static://localhost:" + port));
        properties.getChannel("other").setNegotiationType(NegotiationType.PLAINTEXT);
        StaticApplicationContext context = new StaticApplicationContext();
        context.refresh();
        ReconnectingChannelFactory factory = new ReconnectingChannelFactory(properties, new GlobalClientInterceptorRegistry(context), List.of());
        Server server = null;
        try {
            Channel channel = factory.createChannel("other");
            long downUntil = System.nanoTime() + Duration.ofSeconds(11).toNanos(); // gRPC's own next attempt is then seconds away
            while (System.nanoTime() < downUntil) {
                assertThat(call(channel)).isEqualTo(Status.Code.UNAVAILABLE);
                Thread.sleep(200);
            }
            server = NettyServerBuilder.forPort(port).build().start();
            long started = System.nanoTime();
            while (call(channel) == Status.Code.UNAVAILABLE) Thread.sleep(200);
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofMillis(2500));
        } finally {
            factory.close();
            if (server != null) server.shutdownNow();
        }
    }

    @Test
    void theBackoffIsResetAtMostOnceASecond() {
        ReconnectingChannelFactory.BackoffReset reset = new ReconnectingChannelFactory.BackoffReset();
        reset.channel = mock(ManagedChannel.class);
        for (int i = 0; i < 50; i++) reset.reset();
        verify(reset.channel, times(1)).resetConnectBackoff();
    }
}
