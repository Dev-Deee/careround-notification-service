package com.dayo.careround.notificationservice.config;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import net.devh.boot.grpc.client.channelfactory.GrpcChannelConfigurer;
import net.devh.boot.grpc.client.channelfactory.ShadedNettyChannelFactory;
import net.devh.boot.grpc.client.config.GrpcChannelsProperties;
import net.devh.boot.grpc.client.interceptor.GlobalClientInterceptorRegistry;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * After an outage gRPC keeps its reconnect backoff, which grows to 2 minutes, so calls would go on failing long after the
 * other service is back. Here a call that fails with UNAVAILABLE makes its channel try again at once, at most once a
 * second. The call itself still fails: nothing is retried.
 */
@Component
public class ReconnectingChannelFactory extends ShadedNettyChannelFactory {

    static final long MIN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final Map<String, BackoffReset> resets = new ConcurrentHashMap<>();

    public ReconnectingChannelFactory(GrpcChannelsProperties properties, GlobalClientInterceptorRegistry interceptors,
                                      List<GrpcChannelConfigurer> configurers) {
        super(properties, interceptors, configurers);
    }

    @Override
    protected NettyChannelBuilder newChannelBuilder(String name) {
        BackoffReset reset = new BackoffReset();
        resets.put(name, reset);
        return super.newChannelBuilder(name).intercept(reset);
    }

    @Override
    protected ManagedChannel newManagedChannel(String name) {
        ManagedChannel channel = super.newManagedChannel(name);
        resets.get(name).channel = channel;
        return channel;
    }

    static final class BackoffReset implements ClientInterceptor {

        volatile ManagedChannel channel;
        private final AtomicLong lastReset = new AtomicLong(System.nanoTime() - MIN_INTERVAL_NANOS);

        @Override
        public <Q, A> ClientCall<Q, A> interceptCall(MethodDescriptor<Q, A> method, CallOptions options, Channel next) {
            return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
                @Override
                public void start(Listener<A> listener, Metadata headers) {
                    super.start(new SimpleForwardingClientCallListener<>(listener) {
                        @Override
                        public void onClose(Status status, Metadata trailers) {
                            if (status.getCode() == Status.Code.UNAVAILABLE) reset();
                            super.onClose(status, trailers);
                        }
                    }, headers);
                }
            };
        }

        void reset() {
            ManagedChannel target = channel;
            long now = System.nanoTime(), last = lastReset.get();
            if (target != null && now - last >= MIN_INTERVAL_NANOS && lastReset.compareAndSet(last, now)) target.resetConnectBackoff();
        }
    }
}
