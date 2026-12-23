package com.dayo.careround.notificationservice.grpc;

import com.dayo.careround.roundservice.grpc.EmergencyStatusRequest;
import com.dayo.careround.roundservice.grpc.EmergencyStatusResponse;
import com.dayo.careround.roundservice.grpc.RoundQueryServiceGrpc;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

// Asks round-service itself: what this service knows of an emergency's end arrives through Kafka and can be late.
@Service
public class EmergencyStatusClient {

    @GrpcClient("round-service")
    private RoundQueryServiceGrpc.RoundQueryServiceBlockingStub roundStub;

    @Value("${app.grpc.deadline-ms:5000}")
    private long deadlineMs;

    public EmergencyStatusResponse get(UUID episodeId) {
        return roundStub.withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS)
                .getEmergencyStatus(EmergencyStatusRequest.newBuilder().setEpisodeId(episodeId.toString()).build());
    }
}
