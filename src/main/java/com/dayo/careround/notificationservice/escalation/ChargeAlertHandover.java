package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.repositories.AlertRepository;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.grpc.ChargeNurseClient;
import com.dayo.careround.notificationservice.services.AlertPublisher;
import com.dayo.careround.notificationservice.services.AlertQueryService;
import com.dayo.careround.notificationservice.utils.AlertMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * When charge of a ward changes hands, the charge nurse's unanswered alerts follow it: the old holder may have gone home.
 * It compares them with who holds charge now instead of waiting for an event, so nothing is missed while a service is away.
 * While nobody holds charge, or ward-service does not answer, they stay where they are.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ChargeAlertHandover {

    private final AlertRepository alerts;
    private final AlertGroups groups;
    private final ChargeNurseClient chargeNurses;
    private final AlertPublisher publisher;
    private final TransactionTemplate transaction;
    private final Clock clock;

    @Scheduled(fixedDelayString = "${app.escalation.charge-handover-ms:15000}", scheduler = EscalationSchedulerConfig.SCHEDULER)
    public void followCharge() {
        Map<UUID, Optional<UUID>> holders = new HashMap<>(); // one question per ward, before any lock is taken
        for (Alert alert : alerts.findOpenChargeNurseAlerts(clock.instant().minus(AlertQueryService.DEFAULT_WINDOW))) {
            Optional<UUID> holder = holders.computeIfAbsent(alert.getWardId(), chargeNurses::activeChargeNurse);
            if (holder.isEmpty() || holder.get().equals(alert.getTargetUserId())) continue;
            try {
                move(alert.getPublicId(), alert.getSourceEventId(), alert.getTargetUserId(), holder.get());
            } catch (RuntimeException e) {
                log.warn("Alert {} could not follow charge, will retry: {}", alert.getPublicId(), e.toString());
            }
        }
    }

    private void move(UUID alertId, String sourceEventId, UUID from, UUID to) {
        transaction.executeWithoutResult(tx -> {
            AlertGroup group = groups.lock(sourceEventId);
            Alert alert = group.find(alertId).orElse(null);
            if (alert == null || alert.getAcknowledgedAt() != null || alert.getResolvedAt() != null
                    || !from.equals(alert.getTargetUserId()) || !AlertMapper.requiresAckOf(alert)) return;
            Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
            AlertMessage gone = AlertMessage.of(AlertMessage.ALERT_REASSIGNED, alert, now);
            if (group.hasRecipient(to)) { // has an alert about the same event already: this one only has to leave the old holder
                alert.setResolvedAt(now);
                alerts.save(alert);
                publisher.publishAfterCommit(gone);
                log.info("AUDIT alert {} of ward {} taken from {}: {} has one about the same event", alertId, alert.getWardId(), from, to);
                return;
            }
            alert.setTargetUserId(to);
            alerts.save(alert);
            publisher.publishAfterCommit(gone); // takes it off the old holder's screen
            publisher.publishAfterCommit(AlertMessage.of(AlertMessage.ALERT_RAISED, alert, now));
            log.info("AUDIT alert {} of ward {} followed charge from {} to {}", alertId, alert.getWardId(), from, to);
        });
    }
}
