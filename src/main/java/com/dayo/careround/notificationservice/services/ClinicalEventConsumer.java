package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.grpc.PatientWardClient;
import com.dayo.careround.notificationservice.dto.event.MedicationNotGivenEvent;
import com.dayo.careround.patientservice.grpc.NextOfKinVerificationResponse;
import com.dayo.careround.notificationservice.dto.event.NokVerificationRequestedEvent;
import com.dayo.careround.notificationservice.dto.event.MedicationAdministeredEvent;
import com.dayo.careround.notificationservice.dto.event.MedicationOverdueEvent;
import com.dayo.careround.notificationservice.dto.event.TaskCancelledEvent;
import com.dayo.careround.notificationservice.dto.event.TaskCompletedEvent;
import com.dayo.careround.notificationservice.dto.event.TaskOverdueEvent;
import com.dayo.careround.notificationservice.escalation.HandledEventService;
import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.dto.event.PatientEmergencyDeclaredEvent;
import com.dayo.careround.notificationservice.dto.event.PatientEmergencyResolvedEvent;
import com.dayo.careround.notificationservice.dto.event.PatientDischargedEvent;
import com.dayo.careround.notificationservice.dto.event.PatientReviewCompletedEvent;
import com.dayo.careround.notificationservice.grpc.EmergencyStatusClient;
import com.dayo.careround.notificationservice.grpc.NextOfKinClient;
import com.dayo.careround.notificationservice.utils.IdempotencyKeys;
import com.dayo.careround.patientservice.grpc.NextOfKinResponse;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

// Exceptions propagate to KafkaErrorHandlingConfig (retry, then dead-letter) so a failed
// notification is never committed as if it had been handled.
@Slf4j
@Service
@RequiredArgsConstructor
public class ClinicalEventConsumer {

    private final NextOfKinClient nextOfKinClient;
    private final NotificationService notificationService;
    private final AlertService alertService;
    private final FamilyMessages familyMessages;
    private final HandledEventService handledEventService;
    private final ObjectMapper objectMapper;
    private final EmergencyStatusClient emergencyStatusClient;
    private final PatientWardClient patientWardClient;

    @KafkaListener(topics = "PATIENT_REVIEW_COMPLETED", groupId = "notification-service-group")
    public void handleReviewCompleted(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            PatientReviewCompletedEvent event = objectMapper.readValue(record.value(), PatientReviewCompletedEvent.class);
            notifyNextOfKin(event.patientId(), event.wardId(), IdempotencyKeys.fromRecord(record), "PATIENT_REVIEW_COMPLETED");
        });
    }

    // Only the ward's alert: nothing about the family may delay it or the next emergency. Its own group, because a group reads
    // nothing while it waits for any of its members, and a short session: after Kafka hangs or this service crashes, Kafka
    // waits that long for the connection that is gone (45 s by default).
    @KafkaListener(topics = "PATIENT_EMERGENCY_DECLARED", groupId = "notification-service-emergency-group",
            properties = {"session.timeout.ms=10000", "heartbeat.interval.ms=3000"})
    public void handleEmergencyDeclared(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            PatientEmergencyDeclaredEvent event = objectMapper.readValue(record.value(), PatientEmergencyDeclaredEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            requirePatientId(event.patientId(), "PATIENT_EMERGENCY_DECLARED", key);
            alertService.raiseEmergencyAlert(event, key);
        });
    }

    // The family's message, read separately in its own group. That group starts at the newest event, so families are not
    // messaged about old emergencies when it is first deployed.
    @KafkaListener(topics = "PATIENT_EMERGENCY_DECLARED", groupId = GivenUpEvents.FAMILY_GROUP, properties = "auto.offset.reset=latest")
    public void messageFamilyOfEmergency(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            PatientEmergencyDeclaredEvent event = objectMapper.readValue(record.value(), PatientEmergencyDeclaredEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            requirePatientId(event.patientId(), "PATIENT_EMERGENCY_DECLARED", key);
            try {
                if (notificationService.isRecorded(key)) return; // read again: sent, or already listed as FAILED
                if (!stillActive(key)) {
                    log.warn("Family of patient {} not told of emergency {}: round-service does not show it as active any more", event.patientId(), key);
                    notificationService.recordFailure(key, NotificationChannel.SMS, "", "PATIENT_EMERGENCY_DECLARED",
                            "round-service does not show the emergency as active any more", event.patientId(), wardOf(event.wardId(), event.patientId()));
                    return;
                }
                notifyNextOfKin(event.patientId(), event.wardId(), key, "PATIENT_EMERGENCY_DECLARED");
            } catch (RuntimeException e) {
                throw new FamilyMessageException(e); // retried four times like other events, not without end like the alert
            }
        });
    }

    // Always asked, however new the event looks: its age would come from two clocks, and one that runs ahead made an old
    // emergency look new. Without an answer the message is tried again, then listed as FAILED, where an admin can resend it.
    private boolean stillActive(String key) {
        return EmergencyStatusClient.episodeOf(key).map(episode -> emergencyStatusClient.get(episode).getActive()).orElse(false);
    }

    @KafkaListener(topics = "PATIENT_EMERGENCY_RESOLVED", groupId = "notification-service-group")
    public void handleEmergencyResolved(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            PatientEmergencyResolvedEvent event = objectMapper.readValue(record.value(), PatientEmergencyResolvedEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            requirePatientId(event.patientId(), "PATIENT_EMERGENCY_RESOLVED", key);
            alertService.announceEmergencyResolved(event, key);
            handledEventService.emergencyResolved(key, event.resolvedBy(),
                    event.occurredAt() != null ? event.occurredAt() : event.resolvedAt());
        });
    }

    // Phase 10a care-task events: in-system alerts only, never SMS/email (FR-12.1, PHI stays in the system).
    @KafkaListener(topics = "MEDICATION_OVERDUE", groupId = "notification-service-group")
    public void handleMedicationOverdue(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            MedicationOverdueEvent event = objectMapper.readValue(record.value(), MedicationOverdueEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            requirePatientId(event.patientId(), "MEDICATION_OVERDUE", key);
            alertService.raiseMedicationOverdue(event, key);
        });
    }

    @KafkaListener(topics = "TASK_OVERDUE", groupId = "notification-service-group")
    public void handleTaskOverdue(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            TaskOverdueEvent event = objectMapper.readValue(record.value(), TaskOverdueEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            requirePatientId(event.patientId(), "TASK_OVERDUE", key);
            alertService.raiseTaskOverdue(event, key);
        });
    }

    @KafkaListener(topics = "MEDICATION_ADMINISTERED", groupId = "notification-service-group")
    public void handleMedicationAdministered(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            MedicationAdministeredEvent event = objectMapper.readValue(record.value(), MedicationAdministeredEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            requirePatientId(event.patientId(), "MEDICATION_ADMINISTERED", key);
            handledEventService.medicationAdministered(event.careTaskPublicId(), event.administeredBy(), event.occurredAt());
            alertService.raiseMedicationAdministered(event, key);
        });
    }

    @KafkaListener(topics = "MEDICATION_NOT_GIVEN", groupId = "notification-service-group")
    public void handleMedicationNotGiven(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            MedicationNotGivenEvent event = objectMapper.readValue(record.value(), MedicationNotGivenEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            requirePatientId(event.patientId(), "MEDICATION_NOT_GIVEN", key);
            alertService.raiseMedicationNotGiven(event, key);
        });
    }

    @KafkaListener(topics = "TASK_COMPLETED", groupId = "notification-service-group")
    public void handleTaskCompleted(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            TaskCompletedEvent event = objectMapper.readValue(record.value(), TaskCompletedEvent.class);
            requirePatientId(event.patientId(), "TASK_COMPLETED", IdempotencyKeys.fromRecord(record));
            handledEventService.taskCompleted(event.taskPublicId(), event.completedBy(), event.occurredAt());
        });
    }

    @KafkaListener(topics = "TASK_CANCELLED", groupId = "notification-service-group")
    public void handleTaskCancelled(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            TaskCancelledEvent event = objectMapper.readValue(record.value(), TaskCancelledEvent.class);
            requirePatientId(event.patientId(), "TASK_CANCELLED", IdempotencyKeys.fromRecord(record));
            handledEventService.taskCancelled(event.taskPublicId(), event.cancelledBy(), event.occurredAt());
        });
    }

    // Phase 10c: the patient has left. Stops their open overdue-task and overdue-medication ladders (ALERT_RESOLVED),
    // also ones raised later; never an emergency. No next-of-kin message (later phase).
    @KafkaListener(topics = "PATIENT_DISCHARGED", groupId = "notification-service-group")
    public void handlePatientDischarged(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            PatientDischargedEvent event = objectMapper.readValue(record.value(), PatientDischargedEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            requirePatientId(event.patientPublicId(), "PATIENT_DISCHARGED", key);
            handledEventService.patientDischarged(event.patientPublicId(), event.dischargedBy(), event.dischargedAt());
        });
    }

    // 11a: the one-time code that proves a next of kin holds the phone number on record.
    @KafkaListener(topics = "NOK_VERIFICATION_REQUESTED", groupId = "notification-service-group")
    public void handleNokVerificationRequested(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ListenerErrors.asExceptions(() -> {
            NokVerificationRequestedEvent event = objectMapper.readValue(record.value(), NokVerificationRequestedEvent.class);
            String key = IdempotencyKeys.fromRecord(record);
            if (event.verificationId() == null) {
                throw new IllegalArgumentException("NOK_VERIFICATION_REQUESTED event " + key + " has no verificationId");
            }
            NextOfKinVerificationResponse verification = nextOfKinClient.getVerification(event.verificationId());
            if (!verification.getFound()) {
                notificationService.recordFailure(key, NotificationChannel.SMS, "", "NOK_VERIFICATION_REQUESTED",
                        "the code expired, was used or replaced, or the contact revoked; staff can request a new one", event.patientPublicId(), null);
                return;
            }
            notificationService.sendSecret(key, NotificationChannel.SMS, verification.getPhone(), "NOK_VERIFICATION_REQUESTED",
                    familyMessages.text("NOK_VERIFICATION_REQUESTED", verification.getLanguagePreference(), Map.of("code", verification.getCode())));
        });
    }

    private void notifyNextOfKin(UUID patientId, UUID wardId, String idempotencyKey, String eventType) {
        requirePatientId(patientId, eventType, idempotencyKey);

        Optional<NextOfKinResponse> lookup = nextOfKinClient.getPrimaryNextOfKin(patientId);
        if (lookup.isEmpty()) {
            log.warn("Patient {} is unknown to patient-service — cannot send {} notification", patientId, eventType);
            notificationService.recordFailure(idempotencyKey, NotificationChannel.SMS, "", eventType, "the patient is not known to patient-service", patientId, wardId);
            return;
        }
        NextOfKinResponse kin = lookup.get();

        if (!kin.getFound()) {
            log.info("Family of patient {} not told ({}): {}", patientId, eventType, "NONE_VERIFIED".equals(kin.getReason()) ? "not verified" : "no contact");
            // Visible to admins too.
            notificationService.recordFailure(idempotencyKey, NotificationChannel.SMS, "", eventType,
                    "NONE_VERIFIED".equals(kin.getReason())
                            ? "not verified: no next of kin has verified their phone and agreed to messages"
                            : "no next of kin recorded", patientId, wardOf(wardId, patientId));
            return;
        }

        if (kin.getPhone().isBlank() && kin.getEmail().isBlank()) {
            notificationService.recordFailure(idempotencyKey, NotificationChannel.SMS, "", eventType, "no recipient address", patientId, wardOf(wardId, patientId));
            return;
        }
        boolean hasPhone = !kin.getPhone().isBlank();
        String recipient = hasPhone ? kin.getPhone() : kin.getEmail();
        NotificationChannel channel = hasPhone ? NotificationChannel.SMS : NotificationChannel.EMAIL;

        notificationService.send(
                idempotencyKey,
                channel,
                recipient,
                eventType,
                familyMessages.text(eventType, kin.getLanguagePreference())
        );
    }

    // For the admin, who has to know which ward to ask. Only looked up when a message failed.
    private UUID wardOf(UUID wardId, UUID patientId) {
        return wardId != null ? wardId : patientWardClient.findWardId(patientId).orElse(null);
    }

    private static void requirePatientId(UUID patientId, String eventType, String idempotencyKey) {
        if (patientId == null) {
            throw new IllegalArgumentException(eventType + " event " + idempotencyKey + " has no patientId");
        }
    }
}
