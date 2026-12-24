package com.dayo.careround.notificationservice.data.models;

import jakarta.persistence.*;
import lombok.Data;

import java.time.Instant;
import java.util.UUID;

// An emergency or overdue event that could not be turned into (or taken off) the ward's alert and went to the dead letters. Ids only.
@Data
@Entity
@Table(name = "failed_alerts")
public class FailedAlert {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(nullable = false, unique = true)
    private String sourceEventId;

    @Column(nullable = false)
    private String eventType;

    @Column
    private UUID patientId;

    @Column
    private UUID wardId;

    @Column(nullable = false)
    private String cause;

    @Column(nullable = false)
    private Instant failedAt = Instant.now();
}
