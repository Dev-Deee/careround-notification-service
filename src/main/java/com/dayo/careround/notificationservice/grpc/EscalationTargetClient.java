package com.dayo.careround.notificationservice.grpc;

import com.dayo.careround.caretaskservice.grpc.CareTaskQueryServiceGrpc;
import com.dayo.careround.caretaskservice.grpc.TaskWardRequest;
import com.dayo.careround.notificationservice.data.models.enums.EscalationTargetType;
import com.dayo.careround.roundservice.grpc.RoundQueryServiceGrpc;
import com.dayo.careround.roundservice.grpc.RoundWardRequest;
import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

// The ward of a TASK or ROUND an admin escalates: an admin has no ward of their own.
@Slf4j
@Service
public class EscalationTargetClient {

    @GrpcClient("care-task-service")
    private CareTaskQueryServiceGrpc.CareTaskQueryServiceBlockingStub taskStub;

    @GrpcClient("round-service")
    private RoundQueryServiceGrpc.RoundQueryServiceBlockingStub roundStub;

    @Value("${app.grpc.deadline-ms:5000}")
    private long deadlineMs;

    // Best effort: an escalation is never refused because its ward could not be found. It is then stored without one.
    public Optional<UUID> findWardId(EscalationTargetType type, UUID targetId) {
        try {
            String ward = switch (type) {
                case TASK -> taskStub.withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS)
                        .getTaskWard(TaskWardRequest.newBuilder().setTaskId(targetId.toString()).build()).getWardId();
                case ROUND -> roundStub.withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS)
                        .getRoundWard(RoundWardRequest.newBuilder().setRoundId(targetId.toString()).build()).getWardId();
                case ALERT -> "";
            };
            if (ward.isEmpty()) log.warn("Escalation target {} {} is unknown or has no ward: escalated without a ward", type, targetId);
            return ward.isEmpty() ? Optional.empty() : Optional.of(UUID.fromString(ward));
        } catch (StatusRuntimeException e) {
            log.warn("Could not look up the ward of {} {} ({}): escalated without a ward", type, targetId, e.getStatus().getCode());
            return Optional.empty();
        }
    }
}
