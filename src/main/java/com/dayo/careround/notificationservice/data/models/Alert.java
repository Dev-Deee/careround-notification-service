package com.dayo.careround.notificationservice.data.models;

import com.dayo.careround.notificationservice.data.models.enums.AlertSeverity;
import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import com.dayo.careround.notificationservice.data.models.enums.EscalationState;
import jakarta.persistence.*;
import lombok.Data;

import java.time.Instant;
import java.util.UUID;

@Data
@Entity
@Table(name = "alerts")
public class Alert {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(nullable = false, unique = true, updatable = false)
    private UUID publicId = UUID.randomUUID();

    // Kafka record key of the event that raised this alert (the producer's outbox idempotency key,
    // e.g. "emergency-declared-{episodeId}"). Unique, so a redelivered event cannot create a second alert.
    @Column(nullable = false, unique = true, updatable = false)
    private String sourceEventId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private AlertType type;

    @Column
    private UUID wardId;

    // True when the event arrived without a wardId (producer could not resolve it) and the ward
    // still has to be looked up before the alert can be routed to a ward.
    @Column(nullable = false)
    private boolean wardUnresolved = false;

    @Column
    private UUID patientId;

    @Column(nullable = false, updatable = false)
    private Instant createdAt = Instant.now();

    @Column
    private UUID acknowledgedBy;

    @Column
    private Instant acknowledgedAt;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private EscalationState escalationState = EscalationState.PENDING;

    // Phase 10a, all nullable so ddl-auto can add them to existing rows. Null targetUserId = a ward alert.
    // A targeted alert is for one staff member (user id = JWT sub) and is pushed only to /topic/users/{id}.
    @Column
    private UUID targetUserId;

    // Null on rows created before this column: read as CRITICAL / requiresAck (they were all emergencies).
    @Enumerated(EnumType.STRING)
    @Column
    private AlertSeverity severity;

    @Column
    private Boolean requiresAck;

    @Column
    private UUID taskPublicId;

    // True when an admin acknowledged a targeted alert on the target's behalf (audit).
    @Column
    private Boolean acknowledgedAsAdmin;

    // Phase 10b escalation ladder, all nullable. 0 (or null, on older rows) = original delivery, 1 = charge nurse, 2 = admins.
    @Column
    private Integer escalationLevel;

    // When the next step is due; null once the ladder has finished or stopped (and on older rows: createdAt + level 1 window).
    @Column
    private Instant nextEscalationAt;

    // Set on a level-1 copy: publicId of the original alert. A copy never climbs a ladder of its own.
    @Column
    private UUID escalatedFrom;

    // The ladder was stopped (an acknowledgement, or the event was handled), by whom and why (StopReason name).
    @Column
    private Instant escalationStoppedAt;

    @Column
    private UUID escalationStoppedBy;

    @Column
    private String escalationStopReason;

    // What the alert was about has been dealt with (emergency resolved, medication given, task completed).
    @Column
    private Instant resolvedAt;

    // An administrator answered an emergency: they are phoning the ward. Not an acknowledgement, so it goes on ringing there.
    @Column
    private UUID adminAnsweredBy;

    @Column
    private Instant adminAnsweredAt;

    // Who declared the emergency; they may be of another ward. Null on other alerts and older rows.
    @Column(updatable = false)
    private UUID raisedBy;

    public int levelOrZero() {
        return escalationLevel == null ? 0 : escalationLevel;
    }
}