package com.dayo.careround.notificationservice.dto.response;

import com.dayo.careround.notificationservice.data.models.enums.AlertSeverity;
import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import com.dayo.careround.notificationservice.data.models.enums.EscalationState;

import java.time.Instant;
import java.util.UUID;

// Ids and state only: no names, no clinical detail.
public record AlertResponse(
        UUID publicId,
        AlertType type,
        UUID wardId,
        UUID patientId,
        Instant createdAt,
        UUID acknowledgedBy,
        Instant acknowledgedAt,
        EscalationState escalationState,
        UUID targetUserId, // null = ward alert
        AlertSeverity severity,
        boolean requiresAck,
        UUID taskPublicId,
        Boolean acknowledgedAsAdmin,
        int escalationLevel, // 0 original, 1 charge nurse, 2 admins
        Instant resolvedAt, // when what it was about was dealt with; null while open, and for alerts only acknowledged
        UUID adminAnsweredBy, // an administrator is phoning the ward; acknowledgedAt stays null until the ward itself answers
        Instant adminAnsweredAt
) {}
