package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.data.models.SentNotification;
import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.models.enums.NotificationStatus;
import com.dayo.careround.notificationservice.data.repositories.AlertRepository;
import com.dayo.careround.notificationservice.data.repositories.FailedAlertRepository;
import com.dayo.careround.notificationservice.data.repositories.SentNotificationRepository;
import com.dayo.careround.notificationservice.dto.response.AdminNotificationResponse;
import com.dayo.careround.notificationservice.dto.response.FailedAlertResponse;
import com.dayo.careround.notificationservice.dto.response.PageResponse;
import com.dayo.careround.notificationservice.grpc.PatientWardClient;
import com.dayo.careround.notificationservice.utils.RecipientMasker;
import jakarta.persistence.criteria.Predicate;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class AdminNotificationQueryService {

    public static final int DEFAULT_SIZE = 20;
    public static final int MAX_SIZE = 100;
    private static final Duration LOOK_UP = Duration.ofSeconds(2);

    private final SentNotificationRepository sentNotificationRepository;
    private final FailedAlertRepository failedAlertRepository;
    private final AlertRepository alertRepository;
    private final PatientWardClient patientWards;

    // Newest first. Recipients masked; no message bodies (they are not stored). No transaction: another service may be asked.
    public PageResponse<AdminNotificationResponse> list(NotificationStatus status, NotificationChannel channel,
                                                        Integer page, Integer size) {
        Specification<SentNotification> spec = (root, query, cb) -> {
            List<Predicate> p = new ArrayList<>();
            if (status != null) p.add(cb.equal(root.get("status"), status));
            if (channel != null) p.add(cb.equal(root.get("channel"), channel));
            return cb.and(p.toArray(Predicate[]::new));
        };
        Page<SentNotification> found = sentNotificationRepository.findAll(spec, pageable(page, size, "sentAt"));
        Map<UUID, UUID> wards = missingWards(found.getContent());
        return PageResponse.of(found, n -> new AdminNotificationResponse(
                n.getId(), n.getIdempotencyKey(), n.getEventType(), n.getChannel(), n.getStatus(),
                RecipientMasker.mask(n.getRecipient()), n.getFailureReason(), n.getSentAt(),
                n.getPatientId(), n.getResentAt(), n.getResentBy(),
                n.getWardId() != null || n.getPatientId() == null ? n.getWardId() : wards.get(n.getPatientId())));
    }

    // A message that failed while patient-service was away has no ward. Asked for now, but the list never waits long for it.
    private Map<UUID, UUID> missingWards(List<SentNotification> shown) {
        Map<UUID, UUID> wards = new HashMap<>();
        long until = System.nanoTime() + LOOK_UP.toNanos();
        shown.stream().filter(n -> n.getWardId() == null).map(SentNotification::getPatientId).filter(Objects::nonNull).distinct()
                .takeWhile(p -> System.nanoTime() < until)
                .forEach(p -> patientWards.findWardId(p).ifPresent(w -> wards.put(p, w)));
        return wards;
    }

    // Emergency events that never became an alert, newest first.
    @Transactional(readOnly = true)
    public PageResponse<FailedAlertResponse> failedAlerts(Integer page, Integer size) {
        return PageResponse.of(failedAlertRepository.findAll(pageable(page, size, "failedAt")), f -> new FailedAlertResponse(f.getId(),
                f.getSourceEventId(), f.getEventType(), f.getPatientId(), f.getWardId(), f.getCause(), f.getFailedAt(),
                raisedSince(f.getEventType(), f.getSourceEventId())));
    }

    private Boolean raisedSince(String eventType, String eventId) {
        return switch (eventType) {
            case "PATIENT_EMERGENCY_DECLARED", "TASK_OVERDUE", "MEDICATION_NOT_GIVEN" -> alertRepository.existsBySourceEventId(eventId);
            case "MEDICATION_OVERDUE" -> alertRepository.existsBySourceEventId(eventId + AlertService.CHARGE_NURSE); // the last of its two
            default -> null;
        };
    }

    private static PageRequest pageable(Integer page, Integer size, String newestBy) {
        return PageRequest.of(page == null ? 0 : Math.max(page, 0),
                size == null ? DEFAULT_SIZE : Math.min(Math.max(size, 1), MAX_SIZE),
                Sort.by(Sort.Order.desc(newestBy), Sort.Order.asc("id")));
    }
}
