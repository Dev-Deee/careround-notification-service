package com.dayo.careround.notificationservice.dto.event;

import java.util.UUID;

public record VerificationResentEvent(
        UUID userId,
        String email,
        String purpose // ACTIVATION or NEW_PASSWORD; null from an older auth-service
) {}