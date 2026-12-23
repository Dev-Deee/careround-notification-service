package com.dayo.careround.notificationservice.data.models;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;

import java.time.Instant;
import java.util.UUID;

// "This was dealt with": kept because the handled event can be consumed before the alert it concerns (different Kafka
// topics have no common order). An alert raised later finds its row here and is resolved at once.
@Data
@Entity
@Table(name = "handled_events")
public class HandledEvent {

    @Id
    @Column(length = 100)
    private String matchKey; // emergency-declared-{episodeId} | medication-administered:{task} | task-completed:{task} | patient-discharged:{patient}

    @Column(nullable = false)
    private String reason; // StopReason name

    @Column
    private UUID handledBy;

    @Column(nullable = false)
    private Instant handledAt;
}
