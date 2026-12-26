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
import com.dayo.careround.notificationservice.utils.RecipientMasker;
import jakarta.persistence.criteria.Predicate;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;

@Service
@RequiredArgsConstructor
public class AdminNotificationQueryService {

    public static final int DEFAULT_SIZE = 20;
    public static final int MAX_SIZE = 100;

    private final SentNotificationRepository sentNotificationRepository;
    private final FailedAlertRepository failedAlertRepository;
    private final AlertRepository alertRepository;

    // Newest first. Recipients masked; no message bodies (they are not stored).
    @Transactional(readOnly = true)
    public PageResponse<AdminNotificationResponse> list(NotificationStatus status, NotificationChannel channel,
                                                        Integer page, Integer size) {
        Specification<SentNotification> spec = (root, query, cb) -> {
            List<Predicate> p = new ArrayList<>();
            if (status != null) p.add(cb.equal(root.get("status"), status));
            if (channel != null) p.add(cb.equal(root.get("channel"), channel));
            return cb.and(p.toArray(Predicate[]::new));
        };
        return PageResponse.of(sentNotificationRepository.findAll(spec, pageable(page, size, "sentAt")), n -> new AdminNotificationResponse(
                n.getId(), n.getIdempotencyKey(), n.getEventType(), n.getChannel(), n.getStatus(),
                RecipientMasker.mask(n.getRecipient()), n.getFailureReason(), n.getSentAt(),
                n.getPatientId(), n.getResentAt(), n.getResentBy(), n.getWardId()));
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
