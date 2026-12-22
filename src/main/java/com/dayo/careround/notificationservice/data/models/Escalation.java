package com.dayo.careround.notificationservice.data.models;

import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import jakarta.persistence.*;
import lombok.Data;

import java.time.Instant;
import java.util.UUID;

@Data
@Entity
@Table(name = "escalations")
public class Escalation {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    // raisedBy for an automatic escalation: the column is NOT NULL, so "the system" is stored as the nil UUID
    // (shown as null by the API). See automatic.
    public static final UUID SYSTEM = new UUID(0L, 0L);

    @Column(nullable = false)
    private UUID raisedBy;

    @Column(nullable = false)
    private String targetType; // ALERT | TASK | ROUND

    @Column(nullable = false)
    private UUID targetId;

    @Column(nullable = false, columnDefinition = "TEXT")
    private String reason;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private EscalationStatus status = EscalationStatus.OPEN;

    @Column
    private UUID resolvedBy;

    @Column(nullable = false, updatable = false)
    private Instant createdAt = Instant.now();

    // Phase 10b, all nullable so ddl-auto can add them.
    @Column(updatable = false)
    private UUID publicId = UUID.randomUUID();

    @Column
    private UUID alertPublicId; // the alert, when targetType is ALERT

    @Column
    private String sourceEvent; // automatic escalations: the source event, without recipient suffixes. One per event.

    @Column
    private UUID wardId;

    @Column
    private Integer level;

    @Column
    private Instant resolvedAt;

    @Column(columnDefinition = "TEXT")
    private String resolutionNote;

    @Column
    private Boolean automatic; // raised by the ladder, not by a person

    @Column
    private Boolean resolvedAutomatically; // closed because the alert was acknowledged or its event handled
}