package com.dayo.careround.notificationservice.dto.event;

import java.time.Instant;
import java.util.UUID;

// From care-task-service when a task that had gone OVERDUE is cancelled or retracted by a person (a discharge has its own
// event).
public record TaskCancelledEvent(
        UUID taskPublicId,
        UUID patientId,
        UUID wardId,
        UUID cancelledBy,
        Instant occurredAt
) {}
