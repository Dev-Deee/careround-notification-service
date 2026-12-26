package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.enums.AlertSeverity;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.data.models.enums.EscalationTargetType;
import com.dayo.careround.notificationservice.data.repositories.AlertRepository;
import com.dayo.careround.notificationservice.data.repositories.EscalationRepository;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.dto.request.CreateEscalationRequest;
import com.dayo.careround.notificationservice.dto.response.EscalationResponse;
import com.dayo.careround.notificationservice.dto.response.PageResponse;
import com.dayo.careround.notificationservice.exception.AlertNotFoundException;
import com.dayo.careround.notificationservice.exception.EscalationNotFoundException;
import com.dayo.careround.notificationservice.grpc.ChargeNurseClient;
import com.dayo.careround.notificationservice.grpc.EscalationTargetClient;
import com.dayo.careround.notificationservice.security.CareRoundPrincipal;
import com.dayo.careround.notificationservice.services.AlertPublisher;
import jakarta.persistence.criteria.Predicate;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;

// FR-8.5 / FR-12.2: manual escalation to the admins, the escalation list, and resolving. The charge-nurse check is made
// before any transaction, so no connection is held while ward-service answers.
@Slf4j
@Service
@RequiredArgsConstructor
public class EscalationService {

    public static final int DEFAULT_SIZE = 20;
    public static final int MAX_SIZE = 100;

    private final EscalationRepository escalationRepository;
    private final AlertRepository alertRepository;
    private final ChargeNurseClient chargeNurseClient;
    private final EscalationTargetClient escalationTargetClient;
    private final AlertPublisher alertPublisher;
    private final TransactionTemplate transactionTemplate;
    private final Clock clock;

    public EscalationResponse create(CreateEscalationRequest request, CareRoundPrincipal caller) {
        Alert alert = request.targetType() != EscalationTargetType.ALERT ? null
                : alertRepository.findByPublicId(request.targetId())
                .orElseThrow(() -> new AlertNotFoundException("No alert with that id"));
        // A TASK or ROUND belongs to another service. A nurse's is taken to be of their own ward (not looked up); an admin
        // has no ward, so it comes from the target.
        UUID wardId = alert != null ? alert.getWardId() : caller.assignedWardId();
        requireChargeOrAdmin(wardId, caller);
        UUID targetWardId = alert == null && "ADMIN".equals(caller.role())
                ? escalationTargetClient.findWardId(request.targetType(), request.targetId()).orElse(null) : wardId;

        return transactionTemplate.execute(tx -> {
            Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
            Escalation e = new Escalation();
            e.setRaisedBy(caller.userId());
            e.setAutomatic(false);
            e.setTargetType(request.targetType().name());
            e.setTargetId(request.targetId());
            e.setAlertPublicId(alert == null ? null : alert.getPublicId());
            e.setWardId(targetWardId);
            e.setLevel(2);
            e.setReason(request.reason());
            e.setCreatedAt(now);
            escalationRepository.save(e);
            String eventId = "escalation-" + e.getPublicId();
            alertPublisher.publishAfterCommit(alert != null ? EscalationLadder.escalatedMessage(alert, eventId, now)
                    : new AlertMessage(AlertMessage.SCHEMA_VERSION, AlertMessage.ALERT_ESCALATED, null, eventId,
                    request.targetType().name(), targetWardId, null, now, null, null, AlertSeverity.CRITICAL.name(), null,
                    request.targetType() == EscalationTargetType.TASK ? request.targetId() : null, 2));
            // Ids only: the reason is free text and stays out of the log and of Redis.
            log.info("AUDIT escalation {} created by {} ({}): {} {} ward {}", e.getPublicId(), caller.userId(), caller.role(),
                    e.getTargetType(), e.getTargetId(), targetWardId);
            return toResponse(e);
        });
    }

    // ADMIN: everything. Charge nurse: what they raised, and escalations of their ward's alerts. Newest first.
    public PageResponse<EscalationResponse> list(EscalationStatus status, UUID wardId, Integer page, Integer size,
                                                 CareRoundPrincipal caller) {
        boolean admin = "ADMIN".equals(caller.role());
        if (!admin) {
            if (wardId != null && !wardId.equals(caller.assignedWardId())) throw new AccessDeniedException("Not your ward");
            requireChargeOrAdmin(caller.assignedWardId(), caller);
        }
        Specification<Escalation> spec = (root, query, cb) -> {
            List<Predicate> p = new ArrayList<>();
            if (status != null) p.add(cb.equal(root.get("status"), status));
            if (wardId != null) p.add(cb.equal(root.get("wardId"), wardId));
            if (!admin) {
                p.add(cb.or(cb.equal(root.get("raisedBy"), caller.userId()),
                        cb.and(cb.equal(root.get("targetType"), EscalationTargetType.ALERT.name()),
                                cb.equal(root.get("wardId"), caller.assignedWardId()))));
            }
            return cb.and(p.toArray(Predicate[]::new));
        };
        var pageable = PageRequest.of(page == null ? 0 : Math.max(page, 0),
                size == null ? DEFAULT_SIZE : Math.min(Math.max(size, 1), MAX_SIZE),
                Sort.by(Sort.Order.desc("createdAt"), Sort.Order.asc("id")));
        var found = escalationRepository.findAll(spec, pageable);
        List<UUID> alertIds = found.getContent().stream().map(Escalation::getAlertPublicId).filter(Objects::nonNull).distinct().toList();
        Map<UUID, AlertType> types = alertIds.isEmpty() ? Map.of() : alertRepository.findByPublicIdIn(alertIds).stream()
                .collect(Collectors.toMap(Alert::getPublicId, Alert::getType));
        return PageResponse.of(found, e -> toResponse(e, e.getAlertPublicId() == null ? null : types.get(e.getAlertPublicId())));
    }

    // Idempotent: a repeat (or an escalation already closed by an acknowledgement) returns the original resolution.
    public EscalationResponse resolve(UUID publicId, String note, CareRoundPrincipal caller) {
        return transactionTemplate.execute(tx -> {
            Escalation e = escalationRepository.findByPublicIdForUpdate(publicId)
                    .orElseThrow(() -> new EscalationNotFoundException("No escalation with that id"));
            if (e.getStatus() == EscalationStatus.RESOLVED) return toResponse(e);
            e.setStatus(EscalationStatus.RESOLVED);
            e.setResolvedBy(caller.userId());
            e.setResolvedAt(clock.instant().truncatedTo(ChronoUnit.MICROS));
            e.setResolvedAutomatically(false);
            e.setResolutionNote(note == null || note.isBlank() ? null : note);
            escalationRepository.save(e);
            log.info("AUDIT escalation {} resolved by {} ({})", e.getPublicId(), caller.userId(), caller.role());
            return toResponse(e);
        });
    }

    // Fails closed: ward-service unreachable is 503, not a pass and not a misleading 403.
    private void requireChargeOrAdmin(UUID wardId, CareRoundPrincipal caller) {
        if ("ADMIN".equals(caller.role())) return;
        if (!"NURSE".equals(caller.role()) || wardId == null
                || !chargeNurseClient.requireActiveChargeNurse(wardId).filter(caller.userId()::equals).isPresent()) {
            throw new AccessDeniedException("Only the ward's charge nurse or an admin");
        }
    }

    private EscalationResponse toResponse(Escalation e) {
        return toResponse(e, e.getAlertPublicId() == null ? null
                : alertRepository.findByPublicId(e.getAlertPublicId()).map(Alert::getType).orElse(null));
    }

    private static EscalationResponse toResponse(Escalation e, AlertType alertType) {
        return new EscalationResponse(e.getPublicId(), e.getTargetType(), e.getTargetId(), e.getWardId(), e.getLevel(),
                Escalation.SYSTEM.equals(e.getRaisedBy()) ? null : e.getRaisedBy(), Boolean.TRUE.equals(e.getAutomatic()),
                e.getReason(), e.getStatus(), e.getCreatedAt(), e.getResolvedBy(), e.getResolvedAt(),
                Boolean.TRUE.equals(e.getResolvedAutomatically()), e.getResolutionNote(), alertType);
    }
}
