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
 * The ladder belongs to the source event (AlertGroup): a medication overdue alerts two people but climbs once and makes
 * one escalation. All time comes from the injected clock. Each step runs under the group's row locks and re-checks the
 * rows, so it happens once however many workers, reconciliations or stale queue entries ask for it.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class EscalationLadder {

    public enum Result { GONE, CLOSED, NOT_DUE, TOO_OLD, LEVEL_1, LEVEL_2 }

    public static final String LEVEL_2_SUFFIX = ":escalation-2";
    public static final String TARGET_ALERT = "ALERT";

    private final AlertRepository alertRepository;
    private final AlertGroups alertGroups;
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

    /** Takes the alert's event one step up if it is open and due. */
    public Result advance(UUID alertPublicId) {
        Instant now = clock.instant();
        Alert peek = alertRepository.findByPublicId(alertPublicId).orElse(null);
        if (peek == null) return Result.GONE;
        if (!isOpen(peek)) return Result.CLOSED;
        // The gRPC lookup happens before the transaction: row locks must not be held while ward-service answers.
        Optional<UUID> chargeNurse = peek.levelOrZero() == 0 && peek.getWardId() != null
                ? chargeNurseClient.activeChargeNurse(peek.getWardId()) : Optional.empty();

        return transactionTemplate.execute(tx -> {
            AlertGroup group = alertGroups.lock(peek.getSourceEventId());
            Alert alert = group.find(alertPublicId).orElse(null);
            if (alert == null) return Result.GONE;
            if (!isOpen(alert)) return Result.CLOSED;
            if (group.stopped().isPresent()) { // a sibling raised after the event's ladder was stopped
                Alert by = group.stopped().get();
                boolean recorded = by.getEscalationStoppedAt() != null;
                markStopped(alert, recorded ? by.getEscalationStopReason() : StopReason.ACKNOWLEDGED.name(),
                        recorded ? by.getEscalationStoppedBy() : by.getAcknowledgedBy(), now);
                return Result.CLOSED;
            }
            if (group.level() == 2) { // a sibling raised after the event reached the admins
                toLevel(alert, 2, null);
                return Result.CLOSED;
            }
            Alert lead = group.lead();
            if (dueAt(lead).isAfter(now)) {
                timer.scheduleAfterCommit(alertPublicId, dueAt(lead));
                return Result.NOT_DUE;
            }
            if (tooOld(lead, now)) return Result.TOO_OLD;
            if (group.level() == 0 && mayAlertChargeNurse(group, lead, chargeNurse)) {
                toLevel1(group, lead, chargeNurse.orElseThrow(), now);
                return Result.LEVEL_1;
            }
            toLevel2(group, lead, now);
            return Result.LEVEL_2;
        });
    }

    /** Called in the acknowledging transaction: acknowledging any alert of the event stops the event's ladder. */
    public void onAcknowledged(AlertGroup group, UUID actorId, String actorRole) {
        stop(group, StopReason.ACKNOWLEDGED, actorId, actorRole);
    }

    /** An administrator answered an emergency: nobody further is told, but the ward's alert stays open. */
    public void onAdminAnswered(AlertGroup group, UUID adminId) {
        stop(group, StopReason.ADMIN_ANSWERED, adminId, "ADMIN");
    }

    /**
     * What the event was about has been dealt with. Stops the ladder and announces ALERT_RESOLVED for each of the
     * event's alerts, once, whatever level it had reached and whether or not it was acknowledged.
     */
    public void onHandled(AlertGroup group, StopReason reason, UUID actorId, Instant occurredAt) {
        List<Alert> unresolved = group.all().stream()
                .filter(a -> AlertMapper.requiresAckOf(a) && a.getResolvedAt() == null).toList();
        if (unresolved.isEmpty()) return;
        UUID escalated = group.escalatedAlertId();
        stop(group, reason, actorId, "handled");
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        for (Alert a : unresolved) {
            a.setResolvedAt(now);
            alertRepository.save(a);
            alertPublisher.publishAfterCommit(AlertMessage.of(AlertMessage.ALERT_RESOLVED, a, occurredAt != null ? occurredAt : now)
                    .closing(a.getPublicId().equals(escalated) ? escalated : null));
        }
        log.info("AUDIT event {} handled ({}) by {}: {} alert(s) resolved", group.sourceEvent(), reason, actorId, unresolved.size());
    }

    // The first stop is the one recorded; open automatic escalations are closed either way.
    private void stop(AlertGroup group, StopReason reason, UUID actorId, String actorRole) {
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        for (Alert original : group.originals()) {
            if (!AlertMapper.requiresAckOf(original)) continue;
            markStopped(original, reason.name(), actorId, now);
            timer.removeAfterCommit(original.getPublicId());
        }
        for (Escalation e : escalationRepository.findAutomaticForUpdate(group.sourceEvent(), EscalationStatus.OPEN)) {
            e.setStatus(EscalationStatus.RESOLVED);
            e.setResolvedBy(actorId);
            e.setResolvedAt(now);
            e.setResolvedAutomatically(true);
            e.setResolutionNote(reason.note());
            escalationRepository.save(e);
            log.info("AUDIT escalation {} resolved automatically: {} ({}, {})", e.getPublicId(), reason, actorId, actorRole);
        }
    }

    private void markStopped(Alert alert, String reason, UUID actorId, Instant at) {
        if (alert.getEscalationStoppedAt() != null) return;
        alert.setEscalationStoppedAt(at.truncatedTo(ChronoUnit.MICROS));
        alert.setEscalationStoppedBy(actorId);
        alert.setEscalationStopReason(reason);
        alert.setNextEscalationAt(null);
        alertRepository.save(alert);
    }

    private void toLevel(Alert alert, int level, Instant nextAt) {
        alert.setEscalationLevel(level);
        if (alert.getAcknowledgedAt() == null) alert.setEscalationState(EscalationState.ESCALATED);
        alert.setNextEscalationAt(nextAt);
        alertRepository.save(alert);
    }

    // When this alert's next step is due. Rows from before the ladder have no nextEscalationAt.
    public Instant dueAt(Alert alert) {
        return alert.getNextEscalationAt() != null ? alert.getNextEscalationAt()
                : alert.getCreatedAt().plus(properties.level1Window()).truncatedTo(ChronoUnit.MILLIS);
    }

    // Backfill guard: only for alerts that never escalated. A ladder that already reached the charge nurse is always
    // finished, however long the service was down, so the admins hear about an alert the charge nurse left open.
    public boolean tooOld(Alert alert, Instant now) {
        return alert.levelOrZero() == 0 && alert.getCreatedAt().isBefore(backfillCutoff(now));
    }

    public Instant backfillCutoff(Instant now) {
        return now.minus(properties.backfillMaxAge());
    }

    static boolean isOpen(Alert a) {
        return AlertMapper.requiresAckOf(a) && a.getAcknowledgedAt() == null && a.levelOrZero() < 2
                && a.getEscalatedFrom() == null && a.getEscalationStoppedAt() == null;
    }

    // False = skip level 1. A failed lookup counts as "nobody": reaching the admins late is worse than reaching them early.
    private boolean mayAlertChargeNurse(AlertGroup group, Alert lead, Optional<UUID> chargeNurse) {
        if (chargeNurse.isEmpty()) {
            log.warn("Escalation of event {}: no active charge nurse found for ward {} — straight to admins",
                    group.sourceEvent(), lead.getWardId());
            return false;
        }
        if (group.hasRecipient(chargeNurse.get())) {
            log.info("Escalation of event {}: charge nurse is already a recipient — straight to admins", group.sourceEvent());
            return false;
        }
        return true;
    }

    private void toLevel1(AlertGroup group, Alert lead, UUID chargeNurse, Instant now) {
        if (group.all().stream().noneMatch(a -> a.getEscalatedFrom() != null)) {
            Alert copy = new Alert();
            copy.setSourceEventId(lead.getSourceEventId() + AlertGroup.LEVEL_1_SUFFIX);
            copy.setType(lead.getType());
            copy.setWardId(lead.getWardId());
            copy.setPatientId(lead.getPatientId());
            copy.setTaskPublicId(lead.getTaskPublicId());
            copy.setTargetUserId(chargeNurse);
            copy.setSeverity(AlertSeverity.CRITICAL);
            copy.setRequiresAck(true);
            copy.setEscalationLevel(1);
            copy.setEscalationState(EscalationState.ESCALATED);
            copy.setEscalatedFrom(lead.getPublicId());
            copy.setCreatedAt(now.truncatedTo(ChronoUnit.MICROS));
            alertRepository.saveAndFlush(copy);
            alertPublisher.publishAfterCommit(AlertMessage.of(AlertMessage.ALERT_RAISED, copy, now));
        }
        Instant next = now.plus(properties.level2Window()).truncatedTo(ChronoUnit.MILLIS);
        for (Alert original : group.originals()) {
            toLevel(original, 1, next);
            timer.scheduleAfterCommit(original.getPublicId(), next);
        }
        log.info("AUDIT event {} escalated to level 1 by SYSTEM: charge nurse {} of ward {}",
                group.sourceEvent(), chargeNurse, lead.getWardId());
    }

    private void toLevel2(AlertGroup group, Alert lead, Instant now) {
        for (Alert original : group.originals()) {
            toLevel(original, 2, null);
            timer.removeAfterCommit(original.getPublicId());
        }
        // The group's row locks serialise this check, so there is at most one automatic escalation per source event.
        if (escalationRepository.existsBySourceEventAndAutomaticTrue(group.sourceEvent())) return;
        Escalation e = new Escalation();
        e.setRaisedBy(Escalation.SYSTEM);
        e.setAutomatic(true);
        e.setTargetType(TARGET_ALERT);
        e.setTargetId(lead.getPublicId());
        e.setAlertPublicId(lead.getPublicId());
        e.setSourceEvent(group.sourceEvent());
        e.setWardId(lead.getWardId());
        e.setLevel(2);
        e.setReason("Not acknowledged in time");
        e.setCreatedAt(now.truncatedTo(ChronoUnit.MICROS));
        escalationRepository.save(e);
        alertPublisher.publishAfterCommit(escalatedMessage(lead, group.sourceEvent() + LEVEL_2_SUFFIX, now));
        log.info("AUDIT escalation {} created by SYSTEM: event {} to level 2 (admins)", e.getPublicId(), group.sourceEvent());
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
