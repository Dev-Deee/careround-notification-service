package com.dayo.careround.notificationservice.dto.message;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.utils.AlertMapper;
import java.time.Instant;
import java.util.UUID;

/**
 * Published on the Redis alerts channel for realtime-service (schemaVersion 1, additive only).
 * Ids only: no names, no clinical detail.
 *
 * @param alertId  Alert.publicId; null for ALERT_RESOLVED
 * @param eventId  Kafka record key of the source event (Alert.sourceEventId for ALERT_RAISED)
 * @param wardId   ward publicId; null when it could not be resolved (realtime routes it to admins)
 * @param targetUserId  set for a targeted alert: realtime pushes it only to /topic/users/{targetUserId}
 * @param severity      CRITICAL | HIGH | INFO
 * @param requiresAck   whether the alert must be acknowledged
 * @param taskPublicId  the care task the alert is about, if any
 * @param escalationLevel 0 original delivery, 1 charge-nurse copy, 2 admins. ALERT_ESCALATED always goes to the admin
 *                      topic; for a manual TASK/ROUND escalation alertId and patientId are null
 * @param escalatedAlertId on the one ALERT_ACKNOWLEDGED and the one ALERT_RESOLVED that close an event which had reached the
 *                      admins: the alertId their ALERT_ESCALATED carried. realtime then sends the message to the admin
 *                      topic as well. null on everything else
 */
public record AlertMessage(
        int schemaVersion,
        String kind,
        UUID alertId,
        String eventId,
        String type,
        UUID wardId,
        UUID patientId,
        Instant occurredAt,
        UUID acknowledgedBy,
        UUID targetUserId,
        String severity,
        Boolean requiresAck,
        UUID taskPublicId,
        Integer escalationLevel,
        UUID escalatedAlertId
) {
    public AlertMessage(int schemaVersion, String kind, UUID alertId, String eventId, String type, UUID wardId, UUID patientId,
                        Instant occurredAt, UUID acknowledgedBy, UUID targetUserId, String severity, Boolean requiresAck,
                        UUID taskPublicId, Integer escalationLevel) {
        this(schemaVersion, kind, alertId, eventId, type, wardId, patientId, occurredAt, acknowledgedBy, targetUserId, severity,
                requiresAck, taskPublicId, escalationLevel, null);
    }

    public AlertMessage closing(UUID escalatedAlertId) {
        return new AlertMessage(schemaVersion, kind, alertId, eventId, type, wardId, patientId, occurredAt, acknowledgedBy,
                targetUserId, severity, requiresAck, taskPublicId, escalationLevel, escalatedAlertId);
    }

    public static final int SCHEMA_VERSION = 1;
    public static final String ALERT_RAISED = "ALERT_RAISED";
    public static final String ALERT_RESOLVED = "ALERT_RESOLVED";
    public static final String ALERT_ACKNOWLEDGED = "ALERT_ACKNOWLEDGED";
    public static final String ALERT_ESCALATED = "ALERT_ESCALATED";
    // An administrator is phoning the ward about this emergency. The alert is still open there.
    public static final String ALERT_ADMIN_ANSWERED = "ALERT_ADMIN_ANSWERED";
    // To the old charge nurse only: the alert went to whoever is in charge now.
    public static final String ALERT_REASSIGNED = "ALERT_REASSIGNED";

    // The message for a stored alert (raised or acknowledged), carrying its routing fields.
    public static AlertMessage of(String kind, Alert alert, Instant occurredAt) {
        return new AlertMessage(SCHEMA_VERSION, kind, alert.getPublicId(), alert.getSourceEventId(), alert.getType().name(),
                alert.getWardId(), alert.getPatientId(), occurredAt, alert.getAcknowledgedBy(), alert.getTargetUserId(),
                AlertMapper.severityOf(alert).name(), AlertMapper.requiresAckOf(alert), alert.getTaskPublicId(),
                alert.levelOrZero());
    }
}
