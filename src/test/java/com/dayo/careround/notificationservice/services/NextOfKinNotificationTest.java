package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.data.models.NotificationTemplate;
import com.dayo.careround.notificationservice.data.repositories.NotificationTemplateRepository;
import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.escalation.HandledEventService;
import com.dayo.careround.notificationservice.grpc.NextOfKinClient;
import com.dayo.careround.patientservice.grpc.NextOfKinResponse;
import com.dayo.careround.patientservice.grpc.NextOfKinVerificationResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class NextOfKinNotificationTest {

    private final NextOfKinClient kin = mock(NextOfKinClient.class);
    private final NotificationTemplateRepository templates = mock(NotificationTemplateRepository.class);
    private final NotificationService notifications = mock(NotificationService.class);
    private final ClinicalEventConsumer consumer = new ClinicalEventConsumer(kin, notifications, mock(AlertService.class), new FamilyMessages(templates),
            mock(HandledEventService.class), new ObjectMapper().registerModule(new JavaTimeModule())
            .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false), mock(com.dayo.careround.notificationservice.grpc.EmergencyStatusClient.class), mock(com.dayo.careround.notificationservice.grpc.PatientWardClient.class));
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
        verify(notifications).recordFailure(eq("k"), any(), eq(""), any(), contains("expired"), any(), any());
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
        verify(notifications).recordFailure(eq("k"), any(), eq(""), eq("PATIENT_REVIEW_COMPLETED"), contains("not verified"), eq(patient), any());
        verify(notifications, never()).send(any(), any(), any(), any(), any());
    }

    private void template(String type, String language, String body) {
        NotificationTemplate t = new NotificationTemplate();
        t.setBodyTemplate(body);
        when(templates.findFirstByEventTypeAndLanguageAndChannelOrderById(type, language, NotificationChannel.SMS)).thenReturn(Optional.of(t));
    }

    @Test
    void theMessageIsInTheContactsLanguageOrEnglish() throws Exception {
        UUID patient = UUID.randomUUID();
        when(kin.getPrimaryNextOfKin(patient)).thenReturn(Optional.of(NextOfKinResponse.newBuilder().setFound(true).setPhone("+2348030000000")
                .setLanguagePreference("Igbo").build()));
        var event = new ConsumerRecord<>("PATIENT_REVIEW_COMPLETED", 0, 0L, "k", "{\"patientId\":\"" + patient + "\"}");
        consumer.handleReviewCompleted(event);
        verify(notifications).send(any(), any(), any(), any(), contains("Please contact the ward"));
        template("PATIENT_REVIEW_COMPLETED", "ig", "igbo text");
        consumer.handleReviewCompleted(event);
        verify(notifications).send(any(), any(), any(), any(), eq("igbo text"));
    }

    @Test
    void aBrokenTemplateFallsBackToEnglish() {
        FamilyMessages messages = new FamilyMessages(templates);
        template("PATIENT_EMERGENCY_DECLARED", "yo", "{wardName} ...");
        assertThat(messages.text("PATIENT_EMERGENCY_DECLARED", "yo")).startsWith("Please contact the ward immediately");
        template("NOK_VERIFICATION_REQUESTED", "yo", "text without the code");
        assertThat(messages.text("NOK_VERIFICATION_REQUESTED", "yo", Map.of("code", "012345"))).contains("012345");
        template("NOK_VERIFICATION_REQUESTED", "yo", "koodu: {code}");
        assertThat(messages.text("NOK_VERIFICATION_REQUESTED", " Yoruba ", Map.of("code", "012345"))).isEqualTo("koodu: 012345");
    }

    @Test
    void aPatientNobodyKnowsIsRecordedToo() throws Exception {
        UUID patient = UUID.randomUUID();
        when(kin.getPrimaryNextOfKin(patient)).thenReturn(Optional.empty());
        consumer.handleReviewCompleted(new ConsumerRecord<>("PATIENT_REVIEW_COMPLETED", 0, 0, "k", "{\"patientId\":\"" + patient + "\"}"));
        verify(notifications).recordFailure(eq("k"), any(), eq(""), eq("PATIENT_REVIEW_COMPLETED"), contains("not known"), eq(patient), any());
    }
}
