package com.dayo.careround.notificationservice.dto.request;

import com.dayo.careround.notificationservice.data.models.enums.EscalationTargetType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

// targetId is the target's publicId. Only an ALERT is checked to exist; a TASK or ROUND id is stored as sent.
public record CreateEscalationRequest(
        @NotNull EscalationTargetType targetType,
        @NotNull UUID targetId,
        @NotBlank @Size(max = 1000) String reason
) {}
