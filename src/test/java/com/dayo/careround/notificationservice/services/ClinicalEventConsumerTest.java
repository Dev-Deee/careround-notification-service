package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.config.JacksonConfig;
import com.dayo.careround.notificationservice.escalation.HandledEventService;
import com.dayo.careround.notificationservice.grpc.EmergencyStatusClient;
import com.dayo.careround.notificationservice.grpc.NextOfKinClient;
import com.dayo.careround.patientservice.grpc.NextOfKinResponse;
import com.dayo.careround.roundservice.grpc.EmergencyStatusResponse;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.kafka.annotation.KafkaListener;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

// Which events stop a ladder, with the payloads the producers really send.
class ClinicalEventConsumerTest {

    private final AlertService alerts = mock(AlertService.class);
    private final HandledEventService handled = mock(HandledEventService.class);
    private final NextOfKinClient kin = mock(NextOfKinClient.class);
    private final NotificationService notifications = mock(NotificationService.class);
    private final EmergencyStatusClient emergencies = mock(EmergencyStatusClient.class);
    private final com.dayo.careround.notificationservice.grpc.PatientWardClient wards = mock(com.dayo.careround.notificationservice.grpc.PatientWardClient.class);
    private final ClinicalEventConsumer consumer = new ClinicalEventConsumer(kin,
            notifications, alerts, mock(FamilyMessages.class), handled, new JacksonConfig().objectMapper(), emergencies, wards);
    private final UUID patient = UUID.randomUUID(), task = UUID.randomUUID(), actor = UUID.randomUUID();
    private static final String AT = "2026-01-01T10:00:00Z";

    private static ConsumerRecord<String, String> record(String topic, String key, String json) {
        return new ConsumerRecord<>(topic, 0, 0, key, json);
    }

    @Test
    void emergencyResolvedStillAnnouncesAndThenStopsTheLadder() throws Exception {
        consumer.handleEmergencyResolved(record("PATIENT_EMERGENCY_RESOLVED", "emergency-resolved-1",
                "{\"patientId\":\"%s\",\"wardId\":null,\"resolvedBy\":\"%s\",\"resolvedAt\":\"%s\",\"occurredAt\":\"%s\"}".formatted(patient, actor, AT, AT)));
        InOrder order = inOrder(alerts, handled);
        order.verify(alerts).announceEmergencyResolved(any(), eq("emergency-resolved-1"));
        order.verify(handled).emergencyResolved("emergency-resolved-1", actor, Instant.parse(AT));
    }

    @Test
    void medicationAdministeredStopsTheLadderAndStillRaisesItsInfoAlert() throws Exception {
        consumer.handleMedicationAdministered(record("MEDICATION_ADMINISTERED", "medication-administered-1",
                "{\"patientId\":\"%s\",\"careTaskId\":\"%s\",\"careTaskPublicId\":\"%s\",\"prescribedBy\":\"%s\",\"drugName\":\"x\",\"administeredBy\":\"%s\",\"wardId\":null,\"occurredAt\":\"%s\"}"
                        .formatted(patient, UUID.randomUUID(), task, UUID.randomUUID(), actor, AT)));
        verify(handled).medicationAdministered(task, actor, Instant.parse(AT));
        verify(alerts).raiseMedicationAdministered(any(), eq("medication-administered-1"));
    }

    @Test
    void taskCompletedStopsTheLadderAndRaisesNothing() throws Exception {
        consumer.handleTaskCompleted(record("TASK_COMPLETED", "task-completed-1",
                "{\"taskPublicId\":\"%s\",\"patientId\":\"%s\",\"wardId\":null,\"completedBy\":\"%s\",\"occurredAt\":\"%s\"}".formatted(task, patient, actor, AT)));
        verify(handled).taskCompleted(task, actor, Instant.parse(AT));
        verifyNoInteractions(alerts);
    }

    @Test
    void aFailureToStopIsNotSwallowedSoKafkaRetries() {
        doThrow(new IllegalStateException("db down")).when(handled).taskCompleted(any(), any(), any());
        assertThatThrownBy(() -> consumer.handleTaskCompleted(record("TASK_COMPLETED", "task-completed-1",
                "{\"taskPublicId\":\"%s\",\"patientId\":\"%s\"}".formatted(task, patient)))).hasMessage("db down");
    }

    @Test
    void theListenerIsOnTheTopicCareTaskPublishesTo() throws Exception {
        assertThat(ClinicalEventConsumer.class.getMethod("handleTaskCompleted", ConsumerRecord.class)
                .getAnnotation(KafkaListener.class).topics()).containsExactly("TASK_COMPLETED");
    }

    @Test
    void patientDischargedStopsThePatientsLadders() throws Exception {
        String json = "{\"schemaVersion\":1,\"patientPublicId\":\"" + patient + "\",\"wardId\":\"" + UUID.randomUUID()
                + "\",\"dischargedAt\":\"" + AT + "\",\"dischargedBy\":\"" + actor + "\",\"dischargeNoteId\":\"" + UUID.randomUUID() + "\"}";
        consumer.handlePatientDischarged(record("PATIENT_DISCHARGED", "patient-discharged:" + patient + ":" + AT, json));
        org.mockito.Mockito.verify(handled).patientDischarged(patient, actor, java.time.Instant.parse(AT));
        org.mockito.Mockito.verifyNoInteractions(alerts);
    }

    @Test
    void patientDischargedWithoutAPatientIsAPoisonMessage() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                consumer.handlePatientDischarged(record("PATIENT_DISCHARGED", "k", "{\"wardId\":null}")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private final UUID episode = UUID.randomUUID();

    private void declaredAt(String at) throws Exception {
        clearInvocations(notifications, emergencies);
        when(kin.getPrimaryNextOfKin(patient)).thenReturn(java.util.Optional.of(NextOfKinResponse.newBuilder().setFound(true).setPhone("+2348030000000").build()));
        consumer.messageFamilyOfEmergency(record("PATIENT_EMERGENCY_DECLARED", "emergency-declared-" + episode,
                "{\"patientId\":\"%s\",\"wardId\":null,\"declaredAt\":\"%s\"}".formatted(patient, at)));
    }

    @Test
    void theFamilyIsOnlyToldOfAnEmergencyThatIsStillActive() throws Exception {
        when(emergencies.get(episode)).thenReturn(EmergencyStatusResponse.newBuilder().setFound(true).setActive(true).build());
        declaredAt(AT);
        verify(notifications).send(any(), any(), any(), any(), any());

        for (boolean found : new boolean[]{true, false}) {
            when(emergencies.get(episode)).thenReturn(EmergencyStatusResponse.newBuilder().setFound(found).build());
            declaredAt(AT);
            verify(notifications, never()).send(any(), any(), any(), any(), any());
            verify(notifications).recordFailure(eq("emergency-declared-" + episode), any(), eq(""), any(), org.mockito.ArgumentMatchers.contains("not show the emergency as active"), eq(patient), any());
        }

        when(emergencies.get(episode)).thenThrow(io.grpc.Status.UNAVAILABLE.asRuntimeException());
        assertThatThrownBy(() -> declaredAt(AT)).isInstanceOf(FamilyMessageException.class); // retried, then listed as FAILED
        verify(notifications, never()).send(any(), any(), any(), any(), any());
    }

    @Test
    void theTimesInTheEventDecideNothing() throws Exception {
        when(emergencies.get(episode)).thenReturn(EmergencyStatusResponse.newBuilder().setFound(true).setActive(false).build());
        for (Instant at : new Instant[]{Instant.now(), Instant.now().minusSeconds(3), Instant.now().plusSeconds(3600), Instant.parse(AT)}) {
            declaredAt(at.toString());
            verify(notifications, never()).send(any(), any(), any(), any(), any());
            verify(notifications).recordFailure(eq("emergency-declared-" + episode), any(), eq(""), any(), org.mockito.ArgumentMatchers.contains("not show the emergency as active"), eq(patient), any());
        }
    }

    @Test
    void anEventReadAgainIsNotJudgedAgain() throws Exception {
        when(notifications.isRecorded("emergency-declared-" + episode)).thenReturn(true);
        declaredAt(AT);
        verifyNoInteractions(emergencies);
        verify(notifications, never()).recordFailure(any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    void theWardsAlertForAnOldEmergencyIsRaisedWithoutAskingAnyone() throws Exception {
        consumer.handleEmergencyDeclared(record("PATIENT_EMERGENCY_DECLARED", "emergency-declared-" + episode,
                "{\"patientId\":\"%s\",\"wardId\":null,\"occurredAt\":\"%s\"}".formatted(patient, AT)));
        verify(alerts).raiseEmergencyAlert(any(), eq("emergency-declared-" + episode));
        verifyNoInteractions(emergencies, kin);
    }

    @Test
    void anOldEventThatNamesNoEmergencyIsRecordedAndNotSent() throws Exception {
        consumer.messageFamilyOfEmergency(record("PATIENT_EMERGENCY_DECLARED", "something-else",
                "{\"patientId\":\"%s\",\"wardId\":null,\"declaredAt\":\"%s\"}".formatted(patient, AT)));
        verify(notifications, never()).send(any(), any(), any(), any(), any());
        verify(notifications).recordFailure(eq("something-else"), any(), eq(""), any(), org.mockito.ArgumentMatchers.contains("not show the emergency as active"), eq(patient), any());
        verifyNoInteractions(emergencies);
    }

    @Test
    void theWardsAlertNeverWaitsForTheFamilysMessage() throws Exception {
        var event = record("PATIENT_EMERGENCY_DECLARED", "emergency-declared-" + episode, "{\"patientId\":\"%s\",\"wardId\":null,\"declaredAt\":\"2026-01-01T10:04:30Z\"}".formatted(patient));
        when(emergencies.get(episode)).thenReturn(EmergencyStatusResponse.newBuilder().setFound(true).setActive(true).build());
        when(kin.getPrimaryNextOfKin(patient)).thenThrow(new IllegalStateException("patient-service down"));
        consumer.handleEmergencyDeclared(event);
        verify(alerts).raiseEmergencyAlert(any(), eq("emergency-declared-" + episode));
        verifyNoInteractions(kin);

        clearInvocations(alerts);
        assertThatThrownBy(() -> consumer.messageFamilyOfEmergency(event)).isInstanceOf(FamilyMessageException.class);
        verifyNoInteractions(alerts);

        KafkaListener ward = ClinicalEventConsumer.class.getMethod("handleEmergencyDeclared", ConsumerRecord.class).getAnnotation(KafkaListener.class);
        KafkaListener family = ClinicalEventConsumer.class.getMethod("messageFamilyOfEmergency", ConsumerRecord.class).getAnnotation(KafkaListener.class);
        assertThat(family.topics()).isEqualTo(ward.topics());
        assertThat(family.groupId()).isNotEqualTo(ward.groupId()); // in one group each event would reach only one of them
        assertThat(family.properties()).containsExactly("auto.offset.reset=latest");
    }

    @Test
    void theWardsAlertSharesItsGroupWithNoOtherListenerAndKafkaGivesUpOnALostConnectionSoon() throws Exception {
        KafkaListener ward = ClinicalEventConsumer.class.getMethod("handleEmergencyDeclared", ConsumerRecord.class).getAnnotation(KafkaListener.class);
        var sameGroup = java.util.stream.Stream.of(ClinicalEventConsumer.class, UserEventConsumer.class)
                .flatMap(c -> java.util.Arrays.stream(c.getMethods()))
                .map(m -> m.getAnnotation(KafkaListener.class))
                .filter(l -> l != null && l.groupId().equals(ward.groupId()));
        assertThat(sameGroup).hasSize(1);
        assertThat(ward.properties()).containsExactlyInAnyOrder("session.timeout.ms=10000", "heartbeat.interval.ms=3000");
    }

    @Test
    void aRefusedMedicineIsToldToItsDoctorOnly() throws Exception {
        consumer.handleMedicationNotGiven(record("MEDICATION_NOT_GIVEN", "medication-not-given-1",
                "{\"taskPublicId\":\"%s\",\"patientId\":\"%s\",\"wardId\":null,\"prescribedBy\":\"%s\",\"outcome\":\"REFUSED\",\"refusalKind\":\"UNSAFE\",\"actor\":\"%s\",\"occurredAt\":\"%s\"}"
                        .formatted(task, patient, actor, UUID.randomUUID(), AT)));
        verify(alerts).raiseMedicationNotGiven(argThat(e -> actor.equals(e.prescribedBy()) && task.equals(e.taskPublicId())), eq("medication-not-given-1"));
        verifyNoInteractions(kin, notifications);
    }
}
