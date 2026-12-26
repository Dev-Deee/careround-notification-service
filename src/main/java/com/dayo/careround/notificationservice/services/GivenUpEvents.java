package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.data.models.FailedAlert;
import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.repositories.FailedAlertRepository;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.utils.IdempotencyKeys;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.StatusRuntimeException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/**
 * Called when a listener gives up on an event, before the event goes to the dead letters, which nobody reads. A family message
 * is saved as FAILED (admins can resend it); an emergency or an overdue order or task the ward was not alerted to is logged,
 * saved and pushed to the admins.
 * While the database is away this throws, so the event is not given up on but starts over.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GivenUpEvents {

    public static final String FAMILY_GROUP = "notification-service-family-group";
    private static final String DECLARED = "PATIENT_EMERGENCY_DECLARED";
    private static final Set<String> FAMILY_TOPICS = Set.of("PATIENT_REVIEW_COMPLETED", "NOK_VERIFICATION_REQUESTED");
    private static final Set<String> ALERT_TOPICS = Set.of(DECLARED, "PATIENT_EMERGENCY_RESOLVED", "MEDICATION_OVERDUE", "TASK_OVERDUE", "MEDICATION_NOT_GIVEN");

    private final NotificationService notificationService;
    private final FailedAlertRepository failedAlerts;
    private final AlertPublisher alertPublisher;
    private final ObjectMapper objectMapper;

    // True when the admins can see it. Throws only while the database is away.
    public boolean record(ConsumerRecord<?, ?> record, Exception failure) {
        boolean family = FAMILY_TOPICS.contains(record.topic()) || DECLARED.equals(record.topic()) && FAMILY_GROUP.equals(group(failure));
        if (!family && !ALERT_TOPICS.contains(record.topic())) return false;

        String key = key(record);
        String cause = cause(failure);
        JsonNode event = read(record);
        UUID patientId = id(event, "patientId");
        if (patientId == null) patientId = id(event, "patientPublicId");
        try {
            if (family) notificationService.recordFailure(key, NotificationChannel.SMS, "", record.topic(), cause, patientId, id(event, "wardId"));
            else alertLost(record.topic(), key, cause, patientId, id(event, "wardId"), id(event, "taskPublicId"));
            return true;
        } catch (Throwable e) { // an Error too: it would stop the listener for good
            if (DatabaseOutage.causes(e)) throw e;
            // Trying again would block the events behind this one without end. The dead letters still get it.
            log.error("{} {} was given up on ({}) and could NOT be saved for the admins: {}", record.topic(), key, cause, e.getClass().getSimpleName());
            return false;
        }
    }

    /** An emergency held up because the database is away. The ward cannot be told; the admins still can. */
    public void waiting(ConsumerRecord<?, ?> record) {
        JsonNode event = read(record);
        try {
            announce(record.topic(), key(record), id(event, "patientId"), id(event, "wardId"), null);
        } catch (RuntimeException e) {
            log.error("The admins could not be told of waiting emergency {} either: {}", record.key(), e.getClass().getSimpleName());
        }
    }

    private void alertLost(String topic, String key, String cause, UUID patientId, UUID wardId, UUID task) {
        String event = topic + " " + key;
        log.error("{}{} given up on: {}. Patient {}, ward {}. {}", topic.startsWith("PATIENT_EMERGENCY") ? "EMERGENCY " : "", event, cause, patientId, wardId,
                "PATIENT_EMERGENCY_RESOLVED".equals(topic) ? "The alert may still be escalating" : "The ward may NOT have been alerted");
        try {
            save(topic, key, cause, patientId, wardId);
        } catch (RuntimeException | Error e) {
            if (DatabaseOutage.causes(e)) throw e; // it all starts over: announced then
            announce(topic, key, patientId, wardId, task); // now the only thing the admins get
            throw e;
        }
        announce(topic, key, patientId, wardId, task);
    }

    private void save(String topic, String key, String cause, UUID patientId, UUID wardId) {
        if (failedAlerts.existsBySourceEventId(key)) return; // by an attempt that was interrupted
        FailedAlert failed = new FailedAlert();
        failed.setSourceEventId(key);
        failed.setEventType(topic);
        failed.setPatientId(patientId);
        failed.setWardId(wardId);
        failed.setCause(cause);
        failedAlerts.saveAndFlush(failed);
    }

    // At once on the admins' screens too. alertId is null: there is no alert to acknowledge.
    private void announce(String topic, String key, UUID patientId, UUID wardId, UUID task) {
        if (!"PATIENT_EMERGENCY_RESOLVED".equals(topic)) {
            alertPublisher.publish(new AlertMessage(AlertMessage.SCHEMA_VERSION, AlertMessage.ALERT_ESCALATED, null, key, topic,
                    wardId, patientId, Instant.now(), null, null, Set.of("TASK_OVERDUE", "MEDICATION_NOT_GIVEN").contains(topic) ? "HIGH" : "CRITICAL", false, task, 2));
        }
    }

    @SuppressWarnings("unchecked")
    private static String key(ConsumerRecord<?, ?> record) {
        String key = IdempotencyKeys.fromRecord((ConsumerRecord<String, String>) record);
        return key.length() <= 255 ? key : record.topic() + "-" + record.partition() + "-" + record.offset();
    }

    private static String group(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof ListenerExecutionFailedException e && e.getGroupId() != null) return e.getGroupId();
        }
        return null;
    }

    // The kind of failure, never an exception's message: that can quote the event.
    static String cause(Throwable failure) {
        Throwable last = failure;
        for (Throwable t = failure; t != null; t = t.getCause()) {
            last = t;
            if (t instanceof StatusRuntimeException e) return "another service could not be reached (" + e.getStatus().getCode() + ")";
            if (t instanceof DataAccessException || t instanceof TransactionException) return "the database failed (" + t.getClass().getSimpleName() + ")";
            if (t instanceof JsonProcessingException || t instanceof IllegalArgumentException) return "the event is unusable (" + t.getClass().getSimpleName() + ")";
        }
        return "a programming error (" + last.getClass().getSimpleName() + ")";
    }

    private JsonNode read(ConsumerRecord<?, ?> record) {
        try {
            return record.value() == null ? null : objectMapper.readTree(record.value().toString());
        } catch (JsonProcessingException e) {
            return null;
        }
    }

    private static UUID id(JsonNode event, String field) {
        try {
            return event == null ? null : UUID.fromString(event.path(field).asText());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
