package com.dayo.careround.notificationservice.dto.event;

import java.time.Instant;
import java.util.UUID;

/** outcome: REFUSED or CANCELLED. Never the reason: the doctor reads it in the medication log. */
public record MedicationNotGivenEvent(
        UUID taskPublicId,
        UUID patientId,
        UUID wardId,
        UUID prescribedBy,
        String outcome,
        String refusalKind,
        UUID actor,
        Instant occurredAt
) {}
