package com.dayo.careround.notificationservice.dto.event;

import java.time.Instant;
import java.util.UUID;

// From care-task-service when a task that had gone OVERDUE is completed.
public record TaskCompletedEvent(
        UUID taskPublicId,
        UUID patientId,
        UUID wardId,
        UUID completedBy,
        Instant occurredAt
) {}
