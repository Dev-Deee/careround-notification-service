package com.dayo.careround.notificationservice.dto.response;

import java.time.Instant;
import java.util.UUID;

// alertRaisedSince: the alert exists by now (the event was replayed after a fix).
public record FailedAlertResponse(UUID id, String eventId, String eventType, UUID patientId, UUID wardId, String cause,
                                  Instant failedAt, boolean alertRaisedSince) {}
