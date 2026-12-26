package com.dayo.careround.notificationservice.dto.response;

import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.models.enums.NotificationStatus;

import java.time.Instant;
import java.util.UUID;

// Delivery record for the admin console. The recipient is masked and the message body is never stored or returned.
public record AdminNotificationResponse(
        UUID id,
        String idempotencyKey,
        String eventType,
        NotificationChannel channel,
        NotificationStatus status,
        String recipientMasked,
        String failureReason, // why it failed (kept after a resend); null when it never did, and on old rows
        Instant sentAt,       // when the record was made
        UUID patientId,       // null on old rows, and when the event named no patient
        Instant resentAt,
        UUID resentBy,
        UUID wardId           // which ward to ask; null when it is not known
) {}
