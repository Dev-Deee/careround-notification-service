package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.escalation.HandledEventService;
import com.dayo.careround.notificationservice.grpc.NextOfKinClient;
import com.dayo.careround.patientservice.grpc.NextOfKinResponse;
import com.dayo.careround.patientservice.grpc.NextOfKinVerificationResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class NextOfKinNotificationTest {

    private final NextOfKinClient kin = mock(NextOfKinClient.class);
    private final NotificationService notifications = mock(NotificationService.class);
    private final ClinicalEventConsumer consumer = new ClinicalEventConsumer(kin, notifications, mock(AlertService.class),
            mock(HandledEventService.class), new ObjectMapper().registerModule(new JavaTimeModule())
            .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false));
    private final UUID id = UUID.randomUUID();

    private ConsumerRecord<String, String> verification() {
        return new ConsumerRecord<>("NOK_VERIFICATION_REQUESTED", 0, 0, "k", "{\"schemaVersion\":1,\"verificationId\":\"" + id + "\"}");
    }

    @Test
    void theCodeIsSentAsASecretAndNeverThroughTheOrdinarySend() throws Exception {
        when(kin.getVerification(id)).thenReturn(NextOfKinVerificationResponse.newBuilder().setFound(true)
                .setPhone("+2348030000000").setCode("012345").build());
        consumer.handleNokVerificationRequested(verification());
        verify(notifications).sendSecret(eq("k"), eq(NotificationChannel.SMS), eq("+2348030000000"), any(), contains("012345"));
        verify(notifications, never()).send(any(), any(), any(), any(), any());
    }

    @Test
    void aCodeThatIsNoLongerValidIsRecordedNotSent() throws Exception {
        when(kin.getVerification(id)).thenReturn(NextOfKinVerificationResponse.getDefaultInstance());
        consumer.handleNokVerificationRequested(verification());
        verify(notifications).recordFailure(eq("k"), any(), eq(""), any(), contains("expired"));
        verify(notifications, never()).sendSecret(any(), any(), any(), any(), any());
    }

    @Test
    void anEventWithoutAVerificationIsPoison() {
        assertThatThrownBy(() -> consumer.handleNokVerificationRequested(new ConsumerRecord<>("NOK_VERIFICATION_REQUESTED", 0, 0, "k", "{}")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aFamilyThatCannotBeToldIsRecordedForAdmins() throws Exception {
        UUID patient = UUID.randomUUID();
        when(kin.getPrimaryNextOfKin(patient)).thenReturn(Optional.of(NextOfKinResponse.newBuilder().setReason("NONE_VERIFIED").build()));
        consumer.handleReviewCompleted(new ConsumerRecord<>("PATIENT_REVIEW_COMPLETED", 0, 0, "k", "{\"patientId\":\"" + patient + "\"}"));
        verify(notifications).recordFailure(eq("k"), any(), eq(""), eq("PATIENT_REVIEW_COMPLETED"), contains("consented and verified"));
        verify(notifications, never()).send(any(), any(), any(), any(), any());
    }
}
