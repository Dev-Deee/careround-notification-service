package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.enums.AlertSeverity;
import com.dayo.careround.notificationservice.data.models.enums.EscalationState;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.data.repositories.AlertRepository;
import com.dayo.careround.notificationservice.data.repositories.EscalationRepository;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.grpc.ChargeNurseClient;
import com.dayo.careround.notificationservice.services.AlertPublisher;
import com.dayo.careround.notificationservice.services.AlertService;
import com.dayo.careround.notificationservice.utils.AlertMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * FR-7.3: an alert that must be acknowledged and is not climbs 0 (original) -> 1 (charge nurse) -> 2 (admins).
 * All time comes from the injected clock. Each step runs under the alert's row lock and re-checks the row, so a step
 * happens once however many workers, reconciliations or stale queue entries ask for it.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class EscalationLadder {

    public enum Result { GONE, CLOSED, NOT_DUE, TOO_OLD, LEVEL_1, LEVEL_2 }

    public static final String LEVEL_1_SUFFIX = ":escalation-1";
    public static final String LEVEL_2_SUFFIX = ":escalation-2";
    public static final String TARGET_ALERT = "ALERT";

    private final AlertRepository alertRepository;
    private final EscalationRepository escalationRepository;
    private final ChargeNurseClient chargeNurseClient;
    private final AlertPublisher alertPublisher;
    private final EscalationTimer timer;
    private final TransactionTemplate transactionTemplate;
    private final EscalationProperties properties;
    private final Clock clock;

    // Called in the transaction that stores a new alert, before it is saved.
    public void start(Alert alert) {
        alert.setCreatedAt(clock.instant().truncatedTo(ChronoUnit.MICROS));
        alert.setEscalationLevel(0);
        if (!AlertMapper.requiresAckOf(alert)) return;
        // Whole milliseconds: the queue score is epoch-ms, so a member never comes due before the row says so.
        alert.setNextEscalationAt(alert.getCreatedAt().plus(properties.level1Window()).truncatedTo(ChronoUnit.MILLIS));
        timer.scheduleAfterCommit(alert.getPublicId(), alert.getNextEscalationAt());
    }

    /** Takes the alert one step up if it is open and due. */
    public Result advance(UUID alertPublicId) {
        Instant now = clock.instant();
        Alert peek = alertRepository.findByPublicId(alertPublicId).orElse(null);
        if (peek == null) return Result.GONE;
        if (!isOpen(peek)) return Result.CLOSED;
        // The gRPC lookup happens before the transaction: the row lock must not be held while ward-service answers.
        boolean firstStep = peek.levelOrZero() == 0 && !dueAt(peek).isAfter(now) && !tooOld(peek, now);
        Optional<UUID> chargeNurse = firstStep ? chargeNurseToAlert(peek) : Optional.empty();

        return transactionTemplate.execute(tx -> {
            Alert alert = alertRepository.findByPublicIdForUpdate(alertPublicId).orElse(null);
            if (alert == null) return Result.GONE;
            if (!isOpen(alert)) return Result.CLOSED;
            if (dueAt(alert).isAfter(now)) {
                timer.scheduleAfterCommit(alertPublicId, dueAt(alert));
                return Result.NOT_DUE;
            }
            if (tooOld(alert, now)) return Result.TOO_OLD;
            if (alert.levelOrZero() == 0 && chargeNurse.isPresent()) {
                toLevel1(alert, chargeNurse.get(), now);
                return Result.LEVEL_1;
            }
            toLevel2(alert, now);
            return Result.LEVEL_2;
        });
    }

    /**
     * Called in the acknowledging transaction, with the acknowledged alert's row locked. Acknowledging the original or
     * its level-1 copy stops the ladder and closes the automatic escalation, recording who acknowledged.
     */
    public void onAcknowledged(Alert acknowledged, UUID actorId, String actorRole) {
        Alert original = acknowledged.getEscalatedFrom() == null ? acknowledged
                : alertRepository.findByPublicIdForUpdate(acknowledged.getEscalatedFrom()).orElse(null);
        if (original == null || !AlertMapper.requiresAckOf(original)) return;
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        if (original.getEscalationStoppedAt() == null) {
            original.setEscalationStoppedAt(now);
            original.setEscalationStoppedBy(actorId);
            original.setNextEscalationAt(null);
            alertRepository.save(original);
        }
        for (Escalation e : escalationRepository.findAutomaticForUpdate(original.getPublicId(), EscalationStatus.OPEN)) {
            e.setStatus(EscalationStatus.RESOLVED);
            e.setResolvedBy(actorId);
            e.setResolvedAt(now);
            e.setResolvedAutomatically(true);
            e.setResolutionNote("Alert acknowledged");
            escalationRepository.save(e);
            log.info("AUDIT escalation {} resolved automatically: alert {} acknowledged by {} ({})",
                    e.getPublicId(), original.getPublicId(), actorId, actorRole);
        }
        timer.removeAfterCommit(original.getPublicId());
    }

    // When this alert's next step is due. Rows from before the ladder have no nextEscalationAt.
    public Instant dueAt(Alert alert) {
        return alert.getNextEscalationAt() != null ? alert.getNextEscalationAt()
                : alert.getCreatedAt().plus(properties.level1Window()).truncatedTo(ChronoUnit.MILLIS);
    }

    // Backfill guard. Level 0: the alert's age. A ladder already started is measured from its next due step, so one
    // that reached the charge nurse is not abandoned halfway just because the alert turned old in between.
    public boolean tooOld(Alert alert, Instant now) {
        Instant reference = alert.levelOrZero() > 0 ? dueAt(alert) : alert.getCreatedAt();
        return reference.isBefore(backfillCutoff(now));
    }

    public Instant backfillCutoff(Instant now) {
        return now.minus(properties.backfillMaxAge());
    }

    static boolean isOpen(Alert a) {
        return AlertMapper.requiresAckOf(a) && a.getAcknowledgedAt() == null && a.levelOrZero() < 2
                && a.getEscalatedFrom() == null && a.getEscalationStoppedAt() == null;
    }

    // Empty = skip level 1. A failed lookup counts as "nobody": reaching the admins late is worse than reaching them early.
    private Optional<UUID> chargeNurseToAlert(Alert alert) {
        if (alert.getWardId() == null) {
            log.warn("Escalation of alert {}: ward unknown — straight to admins", alert.getPublicId());
            return Optional.empty();
        }
        Optional<UUID> charge = chargeNurseClient.activeChargeNurse(alert.getWardId());
        if (charge.isEmpty()) {
            log.warn("Escalation of alert {}: no active charge nurse found for ward {} — straight to admins",
                    alert.getPublicId(), alert.getWardId());
            return charge;
        }
        if (alreadyRecipient(alert, charge.get())) {
            log.info("Escalation of alert {}: charge nurse is already a recipient — straight to admins", alert.getPublicId());
            return Optional.empty();
        }
        return charge;
    }

    // The alert is the charge nurse's own, or its event already raised a separate alert for them (medication overdue).
    private boolean alreadyRecipient(Alert alert, UUID chargeNurse) {
        if (chargeNurse.equals(alert.getTargetUserId())) return true;
        String source = alert.getSourceEventId();
        if (!source.endsWith(AlertService.PRESCRIBER)) return false;
        String sibling = source.substring(0, source.length() - AlertService.PRESCRIBER.length()) + AlertService.CHARGE_NURSE;
        return alertRepository.findBySourceEventId(sibling)
                .map(a -> chargeNurse.equals(a.getTargetUserId())).orElse(false);
    }

    private void toLevel1(Alert alert, UUID chargeNurse, Instant now) {
        String copyKey = alert.getSourceEventId() + LEVEL_1_SUFFIX;
        if (!alertRepository.existsBySourceEventId(copyKey)) {
            Alert copy = new Alert();
            copy.setSourceEventId(copyKey);
            copy.setType(alert.getType());
            copy.setWardId(alert.getWardId());
            copy.setPatientId(alert.getPatientId());
            copy.setTaskPublicId(alert.getTaskPublicId());
            copy.setTargetUserId(chargeNurse);
            copy.setSeverity(AlertSeverity.CRITICAL);
            copy.setRequiresAck(true);
            copy.setEscalationLevel(1);
            copy.setEscalationState(EscalationState.ESCALATED);
            copy.setEscalatedFrom(alert.getPublicId());
            copy.setCreatedAt(now.truncatedTo(ChronoUnit.MICROS));
            alertRepository.saveAndFlush(copy);
            alertPublisher.publishAfterCommit(AlertMessage.of(AlertMessage.ALERT_RAISED, copy, now));
        }
        alert.setEscalationLevel(1);
        alert.setEscalationState(EscalationState.ESCALATED);
        alert.setNextEscalationAt(now.plus(properties.level2Window()).truncatedTo(ChronoUnit.MILLIS));
        alertRepository.save(alert);
        timer.scheduleAfterCommit(alert.getPublicId(), alert.getNextEscalationAt());
        log.info("AUDIT alert {} escalated to level 1 by SYSTEM: charge nurse {} of ward {}",
                alert.getPublicId(), chargeNurse, alert.getWardId());
    }

    private void toLevel2(Alert alert, Instant now) {
        alert.setEscalationLevel(2);
        alert.setEscalationState(EscalationState.ESCALATED);
        alert.setNextEscalationAt(null);
        alertRepository.save(alert);
        // The row lock serialises this check, so there is at most one automatic escalation per alert.
        if (escalationRepository.existsByAlertPublicIdAndAutomaticTrue(alert.getPublicId())) return;
        Escalation e = new Escalation();
        e.setRaisedBy(Escalation.SYSTEM);
        e.setAutomatic(true);
        e.setTargetType(TARGET_ALERT);
        e.setTargetId(alert.getPublicId());
        e.setAlertPublicId(alert.getPublicId());
        e.setWardId(alert.getWardId());
        e.setLevel(2);
        e.setReason("Not acknowledged in time");
        e.setCreatedAt(now.truncatedTo(ChronoUnit.MICROS));
        escalationRepository.save(e);
        alertPublisher.publishAfterCommit(escalatedMessage(alert, alert.getSourceEventId() + LEVEL_2_SUFFIX, now));
        log.info("AUDIT escalation {} created by SYSTEM: alert {} to level 2 (admins)", e.getPublicId(), alert.getPublicId());
    }

    // For the admin feed, so never targeted at one user.
    public static AlertMessage escalatedMessage(Alert alert, String eventId, Instant at) {
        return new AlertMessage(AlertMessage.SCHEMA_VERSION, AlertMessage.ALERT_ESCALATED, alert.getPublicId(), eventId,
                alert.getType().name(), alert.getWardId(), alert.getPatientId(), at, alert.getAcknowledgedBy(), null,
                AlertSeverity.CRITICAL.name(), true, alert.getTaskPublicId(), 2);
    }

    public List<Alert> openLadders(Instant now) {
        return alertRepository.findOpenLadders(backfillCutoff(now));
    }

    public long countOpenLadders() {
        return alertRepository.countOpenLadders();
    }
}
