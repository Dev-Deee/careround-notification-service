package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.grpc.EmergencyStatusClient;
import com.dayo.careround.notificationservice.dto.response.EmergencyAlertResponse;
import com.dayo.careround.notificationservice.data.repositories.EscalationRepository;
import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import com.dayo.careround.notificationservice.data.models.Escalation;
import lombok.extern.slf4j.Slf4j;
import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.enums.EscalationState;
import com.dayo.careround.notificationservice.data.repositories.AlertRepository;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.dto.response.AlertResponse;
import com.dayo.careround.notificationservice.escalation.AlertGroup;
import com.dayo.careround.notificationservice.escalation.AlertGroups;
import com.dayo.careround.notificationservice.escalation.EscalationLadder;
import com.dayo.careround.notificationservice.exception.AlertNotFoundException;
import com.dayo.careround.notificationservice.security.CareRoundPrincipal;
import com.dayo.careround.notificationservice.utils.AlertMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

/**
 * Replay and acknowledgement for the alerts realtime-service pushes. Replay is how a tablet recovers alerts
 * it missed while disconnected (Redis pub/sub keeps nothing).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AlertQueryService {

    public static final int MAX_RESULTS = 200;
    public static final Duration DEFAULT_WINDOW = Duration.ofHours(24);

    private final AlertRepository alertRepository;
    private final AlertPublisher alertPublisher;
    private final AlertGroups alertGroups;
    private final EscalationLadder escalationLadder;
    private final EscalationRepository escalationRepository;

    @Transactional(readOnly = true)
    public List<AlertResponse> getWardAlerts(UUID wardId, Instant since, boolean unacknowledgedOnly, CareRoundPrincipal caller) {
        requireWardAccess(wardId, caller);
        Instant from = since != null ? since : Instant.now().minus(DEFAULT_WINDOW);
        PageRequest cap = PageRequest.of(0, MAX_RESULTS);
        List<Alert> alerts = unacknowledgedOnly
                ? alertRepository.findByWardIdAndTargetUserIdIsNullAndCreatedAtGreaterThanEqualAndAcknowledgedAtIsNullOrderByCreatedAtDesc(wardId, from, cap)
                : alertRepository.findByWardIdAndTargetUserIdIsNullAndCreatedAtGreaterThanEqualOrderByCreatedAtDesc(wardId, from, cap);
        return alerts.stream().map(AlertMapper::toResponse).toList();
    }

    /** Every alert of the ward that still waits for an answer. The day's list leaves out what is older, or beyond its cap. */
    @Transactional(readOnly = true)
    public List<AlertResponse> getOpenWardAlerts(UUID wardId, CareRoundPrincipal caller) {
        requireWardAccess(wardId, caller);
        return alertRepository.findOpenOfWard(wardId, PageRequest.of(0, MAX_RESULTS)).stream().map(AlertMapper::toResponse).toList();
    }

    @Transactional(readOnly = true)
    public List<AlertResponse> getMyOpenAlerts(CareRoundPrincipal caller) {
        return alertRepository.findOpenOfUser(caller.userId(), PageRequest.of(0, MAX_RESULTS)).stream().map(AlertMapper::toResponse).toList();
    }

    // The caller's own targeted alerts (how an offline doctor recovers what was pushed to /topic/users/{id}).
    // Same window and cap as the ward replay.
    @Transactional(readOnly = true)
    public List<AlertResponse> getMyAlerts(Instant since, boolean unacknowledgedOnly, CareRoundPrincipal caller) {
        Instant from = since != null ? since : Instant.now().minus(DEFAULT_WINDOW);
        PageRequest cap = PageRequest.of(0, MAX_RESULTS);
        List<Alert> alerts = unacknowledgedOnly
                ? alertRepository.findByTargetUserIdAndCreatedAtGreaterThanEqualAndAcknowledgedAtIsNullOrderByCreatedAtDesc(caller.userId(), from, cap)
                : alertRepository.findByTargetUserIdAndCreatedAtGreaterThanEqualOrderByCreatedAtDesc(caller.userId(), from, cap);
        return alerts.stream().map(AlertMapper::toResponse).toList();
    }

    @Transactional(readOnly = true)
    public List<AlertResponse> getUnresolvedWardAlerts() {
        return alertRepository.findByWardUnresolvedTrueAndAcknowledgedAtIsNullOrderByCreatedAtDesc(PageRequest.of(0, MAX_RESULTS))
                .stream().map(AlertMapper::toResponse).toList();
    }

    /**
     * Idempotent: the first acknowledgement is recorded and announced (ALERT_ACKNOWLEDGED, after commit);
     * a repeat returns the original acknowledgement and publishes nothing.
     */
    @Transactional
    public AlertResponse acknowledge(UUID alertPublicId, CareRoundPrincipal caller) {
        AlertGroup group = alertGroups.lock(alertRepository.findSourceEventIdByPublicId(alertPublicId)
                .orElseThrow(() -> new AlertNotFoundException("No alert with that id")));
        Alert alert = group.find(alertPublicId).orElseThrow(() -> new AlertNotFoundException("No alert with that id"));
        if (alert.getTargetUserId() != null) {
            // A targeted alert: only its target, or an admin (recorded as acknowledgedAsAdmin and logged).
            if (!alert.getTargetUserId().equals(caller.userId()) && !"ADMIN".equals(caller.role())) {
                throw new AccessDeniedException("This alert is addressed to someone else");
            }
        } else {
            // A ward alert. One without a ward (wardUnresolved) can only be acknowledged by an admin.
            requireWardAccess(alert.getWardId(), caller);
        }

        if (alert.getAcknowledgedAt() != null) {
            return AlertMapper.toResponse(alert);
        }
        // Without a ward only administrators ever see it, so their answer has to close it as before.
        if ("ADMIN".equals(caller.role()) && alert.getType() == AlertType.PATIENT_EMERGENCY_DECLARED && alert.getWardId() != null) {
            return answerAsAdmin(group, alert, caller);
        }

        // Postgres keeps microseconds: truncate so this response, the pushed message and every repeat agree.
        Instant at = Instant.now().truncatedTo(ChronoUnit.MICROS);
        // Only the first acknowledgement of an event that had reached the admins closes it for them, under the id they know.
        UUID closes = group.stopped().isEmpty() || group.onlyAdminAnswered() ? group.escalatedAlertId() : null;
        if ("ADMIN".equals(caller.role()) && alert.getType() == AlertType.PATIENT_EMERGENCY_DECLARED) { // no ward knows of it
            alert.setAdminAnsweredBy(caller.userId());
            alert.setAdminAnsweredAt(at);
        }
        markAcknowledged(alert, caller, at, closes);
        // An original and its level-1 copy are the same alert to two people: acknowledging one acknowledges the other.
        // Siblings (another recipient's alert for the same event) are not marked; only the ladder stops for them.
        List<Alert> counterparts = alert.getEscalatedFrom() != null
                ? group.find(alert.getEscalatedFrom()).stream().toList() : group.copiesOf(alert);
        counterparts.stream().filter(a -> a.getAcknowledgedAt() == null).forEach(a -> markAcknowledged(a, caller, at, closes));
        if (AlertMapper.requiresAckOf(alert)) {
            escalationLadder.onAcknowledged(group, caller.userId(), caller.role());
        }
        return AlertMapper.toResponse(alert);
    }

    /** Often not a care giver, and not in the room: the climb stops, but the ward goes on ringing until somebody there answers. */
    private AlertResponse answerAsAdmin(AlertGroup group, Alert alert, CareRoundPrincipal caller) {
        if (alert.getAdminAnsweredAt() != null) return AlertMapper.toResponse(alert);
        Instant at = Instant.now().truncatedTo(ChronoUnit.MICROS);
        UUID closes = group.escalatedAlertId();
        for (Alert a : group.all()) {
            if (a.getAcknowledgedAt() != null) continue;
            a.setAdminAnsweredBy(caller.userId());
            a.setAdminAnsweredAt(at);
            alertRepository.save(a);
            alertPublisher.publishAfterCommit(AlertMessage.of(AlertMessage.ALERT_ADMIN_ANSWERED, a, at)
                    .closing(a.getEscalatedFrom() == null ? closes : null));
        }
        escalationLadder.onAdminAnswered(group, caller.userId());
        log.info("AUDIT admin {} answered emergency {}: phoning the ward", caller.userId(), alert.getSourceEventId());
        return AlertMapper.toResponse(alert);
    }

    /**
     * For whoever declared the emergency, whatever their ward, and for anyone who then finds it active already: ids and times
     * only, for an episode they must know. Acknowledged means by the ward: an administrator's answer is kept apart, always.
     */
    @Transactional(readOnly = true)
    public EmergencyAlertResponse getEmergencyAlert(UUID episodeId, CareRoundPrincipal caller) {
        String key = EmergencyStatusClient.keyOf(episodeId);
        Alert alert = alertRepository.findBySourceEventId(key).orElse(null);
        if (alert == null) {
            return new EmergencyAlertResponse(episodeId, false, null, null, false, null, null, null, null, null, null, null);
        }
        boolean byTheWard = alert.getWardId() != null;
        Instant charge = alertRepository.findBySourceEventId(key + AlertGroup.LEVEL_1_SUFFIX).map(Alert::getCreatedAt).orElse(null);
        Instant admins = escalationRepository.findFirstBySourceEventAndAutomaticTrue(key).map(Escalation::getCreatedAt).orElse(null);
        return new EmergencyAlertResponse(episodeId, true, alert.getPublicId(), alert.getCreatedAt(), alert.getWardId() != null,
                byTheWard ? alert.getAcknowledgedBy() : null, byTheWard ? alert.getAcknowledgedAt() : null,
                alert.getAdminAnsweredBy(), alert.getAdminAnsweredAt(),
                charge, admins, alert.getResolvedAt());
    }

    private void markAcknowledged(Alert alert, CareRoundPrincipal caller, Instant at, UUID closes) {
        alert.setAcknowledgedBy(caller.userId());
        alert.setAcknowledgedAt(at);
        alert.setEscalationState(EscalationState.ACKNOWLEDGE);
        boolean forSomeoneElse = alert.getTargetUserId() != null && !alert.getTargetUserId().equals(caller.userId());
        if (forSomeoneElse && "ADMIN".equals(caller.role())) {
            alert.setAcknowledgedAsAdmin(true);
            log.info("AUDIT admin {} acknowledged alert {} addressed to {}", caller.userId(), alert.getPublicId(), alert.getTargetUserId());
        }
        alertRepository.save(alert);
        alertPublisher.publishAfterCommit(AlertMessage.of(AlertMessage.ALERT_ACKNOWLEDGED, alert, at)
                .closing(alert.getEscalatedFrom() == null ? closes : null)); // not on the copy's message as well
    }

    // ADMIN: any ward. DOCTOR/NURSE: only the ward in their token. Everyone else: denied.
    private static void requireWardAccess(UUID wardId, CareRoundPrincipal caller) {
        if ("ADMIN".equals(caller.role())) {
            return;
        }
        boolean clinical = "DOCTOR".equals(caller.role()) || "NURSE".equals(caller.role());
        if (!clinical || wardId == null || !wardId.equals(caller.assignedWardId())) {
            throw new AccessDeniedException("Not your ward");
        }
    }
}
