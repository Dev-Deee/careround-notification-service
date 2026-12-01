package com.dayo.careround.notificationservice.dto.request;

import jakarta.validation.constraints.Size;

public record ResolveEscalationRequest(@Size(max = 1000) String resolutionNote) {}
