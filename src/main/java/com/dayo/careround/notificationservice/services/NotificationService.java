package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.utils.RecipientMasker;
import org.springframework.beans.factory.annotation.Value;
import com.dayo.careround.notificationservice.data.models.SentNotification;
import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.models.enums.NotificationStatus;
import com.dayo.careround.notificationservice.data.repositories.SentNotificationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final SentNotificationRepository sentNotificationRepository;
    private final TransactionTemplate transactionTemplate;

    // Dev default true (developers copy activation links from the console); false in production.
    @Value("${app.notification.log-delivery-payload:true}")
    private boolean logDeliveryPayload = true;

    public void send(String idempotencyKey, NotificationChannel channel, String recipient,
                     String eventType, String body) {
        send(idempotencyKey, channel, recipient, eventType, body, logDeliveryPayload);
    }

    // For a body holding a one-time code: never logged, whatever log-delivery-payload says.
    public void sendSecret(String idempotencyKey, NotificationChannel channel, String recipient,
                           String eventType, String body) {
        send(idempotencyKey, channel, recipient, eventType, body, false);
    }

    private void send(String idempotencyKey, NotificationChannel channel, String recipient,
                      String eventType, String body, boolean logBody) {

        if (sentNotificationRepository.existsByIdempotencyKey(idempotencyKey)) {
            log.info("Notification with key {} already sent — skipping duplicate", idempotencyKey);
            return;
        }

        if (recipient == null || recipient.isBlank()) {
            recordFailure(idempotencyKey, channel, "", eventType, "no recipient address");
            return;
        }

        // Claim the key before sending. The insert holds the unique index on idempotency_key until
        // commit, so a concurrent send of the same key blocks and then fails instead of sending twice.
        // If dispatch throws, the claim rolls back and the record can be retried.
        try {
            transactionTemplate.executeWithoutResult(tx -> {
                sentNotificationRepository.saveAndFlush(newRecord(idempotencyKey, channel, recipient, eventType, NotificationStatus.SENT));
                dispatch(idempotencyKey, channel, recipient, body, logBody);
            });
        } catch (DataIntegrityViolationException e) {
            if (!sentNotificationRepository.existsByIdempotencyKey(idempotencyKey)) {
                throw e;
            }
            log.info("Notification with key {} claimed concurrently — skipping duplicate", idempotencyKey);
        }
    }

    public boolean isRecorded(String idempotencyKey) {
        return sentNotificationRepository.existsByIdempotencyKey(idempotencyKey);
    }

    // Records a notification that could not be sent so it is visible to admins (and not silently dropped).
    public void recordFailure(String idempotencyKey, NotificationChannel channel, String recipient,
                              String eventType, String reason) {
        recordFailure(idempotencyKey, channel, recipient, eventType, reason, null, null);
    }

    // With the patient, a family message can be resent later.
    public void recordFailure(String idempotencyKey, NotificationChannel channel, String recipient,
                              String eventType, String reason, UUID patientId, UUID wardId) {
        if (sentNotificationRepository.existsByIdempotencyKey(idempotencyKey)) {
            log.info("Notification with key {} already recorded — skipping duplicate", idempotencyKey);
            return;
        }
        log.warn("Notification {} [{} -> {}] not sent: {}", idempotencyKey, channel, RecipientMasker.mask(recipient), reason);
        try {
            SentNotification failed = newRecord(idempotencyKey, channel, recipient, eventType, NotificationStatus.FAILED);
            failed.setFailureReason(reason);
            failed.setPatientId(patientId);
            failed.setWardId(wardId);
            sentNotificationRepository.saveAndFlush(failed);
        } catch (DataIntegrityViolationException e) {
            if (!sentNotificationRepository.existsByIdempotencyKey(idempotencyKey)) {
                throw e;
            }
            log.info("Notification with key {} already recorded — skipping duplicate", idempotencyKey);
        }
    }

    // False when it was sent in the meantime. If dispatch throws, the record stays FAILED.
    public boolean resend(UUID id, NotificationChannel channel, String recipient, String body, UUID adminId) {
        return Boolean.TRUE.equals(transactionTemplate.execute(tx -> {
            SentNotification failed = sentNotificationRepository.findForResend(id).orElseThrow();
            if (failed.getStatus() == NotificationStatus.SENT) return false;
            failed.setChannel(channel);
            failed.setRecipient(recipient);
            failed.setStatus(NotificationStatus.SENT);
            failed.setResentAt(Instant.now());
            failed.setResentBy(adminId);
            sentNotificationRepository.saveAndFlush(failed);
            dispatch(failed.getIdempotencyKey(), channel, recipient, body, logDeliveryPayload);
            return true;
        }));
    }

    private void dispatch(String idempotencyKey, NotificationChannel channel, String recipient, String body, boolean logBody) {
        // Real send would happen here (SendGrid/Twilio API call).
        // Stopgap: console-log, same pattern used everywhere else in this project.
        // Recipients are always masked. The body (it can hold an activation link) only with log-delivery-payload.
        if (logBody) {
            log.info("NOTIFICATION [{} -> {}] key={}: {}", channel, RecipientMasker.mask(recipient), idempotencyKey, body);
        } else {
            log.info("NOTIFICATION [{} -> {}] key={}", channel, RecipientMasker.mask(recipient), idempotencyKey);
        }
    }

    private SentNotification newRecord(String idempotencyKey, NotificationChannel channel, String recipient,
                                       String eventType, NotificationStatus status) {
        SentNotification record = new SentNotification();
        record.setIdempotencyKey(idempotencyKey);
        record.setChannel(channel);
        record.setRecipient(recipient);
        record.setEventType(eventType);
        record.setStatus(status);
        return record;
    }
}
