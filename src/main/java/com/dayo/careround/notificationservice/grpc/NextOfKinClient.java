package com.dayo.careround.notificationservice.grpc;

import com.dayo.careround.patientservice.grpc.NextOfKinRequest;
import com.dayo.careround.patientservice.grpc.NextOfKinResponse;
import com.dayo.careround.patientservice.grpc.NextOfKinVerificationRequest;
import com.dayo.careround.patientservice.grpc.NextOfKinVerificationResponse;
import com.dayo.careround.patientservice.grpc.PatientCensusServiceGrpc;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class NextOfKinClient {

    @GrpcClient(value = "patient-service", interceptors = CallerKey.class)
    private PatientCensusServiceGrpc.PatientCensusServiceBlockingStub patientStub;

    // Calls run on Kafka listener threads; without a deadline a hung peer blocks the listener indefinitely.
    @Value("${app.grpc.deadline-ms:5000}")
    private long deadlineMs;

    // found is false once the code expired, was used or replaced, or the consent was withdrawn. A failure to reach
    // patient-service propagates, so the record is retried while the code is still valid.
    public NextOfKinVerificationResponse getVerification(UUID verificationId) {
        return patientStub.withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS).getNextOfKinVerification(
                NextOfKinVerificationRequest.newBuilder().setVerificationId(verificationId.toString()).build());
    }

    // Empty when patient-service does not know the patient (NOT_FOUND). INVALID_ARGUMENT becomes an
    // IllegalArgumentException so the error handler dead-letters it without retrying; other statuses
    // (UNAVAILABLE, DEADLINE_EXCEEDED, ...) propagate and are retried as transient.
    public Optional<NextOfKinResponse> getPrimaryNextOfKin(UUID patientId) {
        NextOfKinRequest request = NextOfKinRequest.newBuilder()
                .setPatientId(patientId.toString())
                .build();
        try {
            return Optional.of(onlyVerified(patientStub.withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS).getPrimaryNextOfKin(request)));
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return Optional.empty();
            }
            if (e.getStatus().getCode() == Status.Code.INVALID_ARGUMENT) {
                throw new IllegalArgumentException("patient-service rejected patient id " + patientId + ": "
                        + e.getStatus().getDescription(), e);
            }
            throw e;
        }
    }

    // A patient-service from before 11a returns the first contact, verified or not, and does not say so.
    private static NextOfKinResponse onlyVerified(NextOfKinResponse kin) {
        return kin.getFound() && !kin.getVerified() ? NextOfKinResponse.newBuilder().setReason("NONE_VERIFIED").build() : kin;
    }
}
