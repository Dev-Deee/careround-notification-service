package com.dayo.careround.notificationservice.grpc;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Tells auth-service and patient-service who is asking for activation links, one-time codes and family contacts. */
@Component
public class CallerKey implements ClientInterceptor {

    static final Metadata.Key<String> KEY = Metadata.Key.of("x-caller-key", Metadata.ASCII_STRING_MARSHALLER);

    private final String key;

    public CallerKey(@Value("${app.grpc.notification-key}") String key) {
        if (key.length() < 32) throw new IllegalStateException("NOTIFICATION_GRPC_KEY must be a random value of at least 32 characters");
        this.key = key;
    }

    @Override
    public <Q, A> ClientCall<Q, A> interceptCall(MethodDescriptor<Q, A> method, CallOptions options, Channel next) {
        return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, options)) {
            @Override
            public void start(Listener<A> listener, Metadata headers) {
                headers.put(KEY, key);
                super.start(listener, headers);
            }
        };
    }
}
