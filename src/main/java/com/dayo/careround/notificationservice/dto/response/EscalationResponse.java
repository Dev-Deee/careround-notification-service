package com.dayo.careround.notificationservice.dto.response;

import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;

import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import java.time.Instant;
import java.util.UUID;

public record EscalationResponse(
        UUID publicId,
        String targetType,
        UUID targetId,
        UUID wardId,
        Integer level,
        UUID raisedBy, // null = raised automatically
        boolean automatic,
        String reason,
        EscalationStatus status,
        Instant createdAt,
        UUID resolvedBy,
        Instant resolvedAt,
        boolean resolvedAutomatically, // closed because the alert was acknowledged; resolvedBy acknowledged it
        String resolutionNote,
        AlertType alertType // what the alert is about, e.g. PATIENT_EMERGENCY_DECLARED; null for a TASK or ROUND, or an alert that is gone
) {}
