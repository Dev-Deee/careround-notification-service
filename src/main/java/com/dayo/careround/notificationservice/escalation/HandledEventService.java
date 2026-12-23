package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.HandledEvent;
import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import com.dayo.careround.notificationservice.data.repositories.AlertRepository;
import com.dayo.careround.notificationservice.data.repositories.HandledEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Stops the ladder when what the alert was about has been dealt with. The order of two transactions matters: the
 * handled event commits its row and only then looks for alerts, while raising an alert commits it and only then looks
 * for the row. Whichever comes second sees the other, so the alert is resolved in either order. Redelivery is harmless.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HandledEventService {

    private static final String DECLARED = "emergency-declared-";
    private static final String RESOLVED = "emergency-resolved-";
    private static final String DISCHARGED = "patient-discharged:";
    private static final List<AlertType> OVERDUE = List.of(AlertType.TASK_OVERDUE, AlertType.MEDICATION_OVERDUE);

    private final HandledEventRepository handledEventRepository;
    private final AlertRepository alertRepository;
    private final AlertGroups alertGroups;
    private final EscalationLadder ladder;
    private final TransactionTemplate transactionTemplate;
    private final Clock clock;

    // The resolved event carries no episode id; its record key does, as the declared event's does.
    public void emergencyResolved(String recordKey, UUID resolvedBy, Instant at) {
        if (!recordKey.startsWith(RESOLVED)) {
            log.warn("PATIENT_EMERGENCY_RESOLVED {}: key does not name the episode — ladder not stopped", recordKey);
            return;
        }
        handle(DECLARED + recordKey.substring(RESOLVED.length()), StopReason.EMERGENCY_RESOLVED, resolvedBy, at);
    }

    // Every alert about the task that must be acknowledged: one is a TASK_OVERDUE if the medication details came late.
    public void medicationAdministered(UUID taskPublicId, UUID administeredBy, Instant at) {
        handleTask(taskPublicId, StopReason.MEDICATION_ADMINISTERED, administeredBy, at);
    }

    public void taskCompleted(UUID taskPublicId, UUID completedBy, Instant at) {
        handleTask(taskPublicId, StopReason.TASK_COMPLETED, completedBy, at);
    }

    // Every alert about the task: an order that has been cancelled is no longer owed, medication or not.
    public void taskCancelled(UUID taskPublicId, UUID cancelledBy, Instant at) {
        handleTask(taskPublicId, StopReason.TASK_CANCELLED, cancelledBy, at);
    }

    // PATIENT_DISCHARGED: the patient's overdue-task and overdue-medication alerts, whenever they were raised, because the
    // discharge cancels the tasks themselves. Never an emergency: one declared while the discharge was being committed is
    // still active, and only resolving it ends its alert.
    public void patientDischarged(UUID patientPublicId, UUID dischargedBy, Instant dischargedAt) {
        if (patientPublicId == null) {
            throw new IllegalArgumentException("PATIENT_DISCHARGED without a patientPublicId");
        }
        handle(DISCHARGED + patientPublicId, StopReason.PATIENT_DISCHARGED, dischargedBy, dischargedAt);
    }

    /** After an overdue alert has been raised: as {@link #applyToRaised(String, UUID)}, and also if the patient was discharged first. */
    public void applyToRaised(String sourceEvent, UUID taskPublicId, UUID patientPublicId) {
        applyToRaised(sourceEvent, taskPublicId);
        if (patientPublicId == null) return;
        handledEventRepository.findById(DISCHARGED + patientPublicId)
                .ifPresent(d -> transactionTemplate.executeWithoutResult(tx -> ladder.onHandled(alertGroups.lock(sourceEvent),
                        StopReason.PATIENT_DISCHARGED, d.getHandledBy(), d.getHandledAt())));
    }

    /** After an alert has been raised (or found already raised): resolves it if its event was handled first. */
    public void applyToRaised(String sourceEvent, UUID taskPublicId) {
        if (taskPublicId == null) {
            handledEventRepository.findById(sourceEvent).ifPresent(this::apply);
            return;
        }
        for (StopReason reason : List.of(StopReason.MEDICATION_ADMINISTERED, StopReason.TASK_COMPLETED, StopReason.TASK_CANCELLED)) {
            handledEventRepository.findById(taskKey(reason, taskPublicId)).ifPresent(this::apply);
        }
    }

    private void handleTask(UUID taskPublicId, StopReason reason, UUID actor, Instant at) {
        if (taskPublicId == null) {
            log.warn("{} event without a task publicId — ladder not stopped", reason);
            return;
        }
        handle(taskKey(reason, taskPublicId), reason, actor, at);
    }

    private void handle(String matchKey, StopReason reason, UUID actor, Instant at) {
        HandledEvent event = new HandledEvent();
        event.setMatchKey(matchKey);
        event.setReason(reason.name());
        event.setHandledBy(actor);
        event.setHandledAt((at != null ? at : clock.instant()).truncatedTo(ChronoUnit.MICROS));
        if (!handledEventRepository.existsById(matchKey)) {
            try {
                handledEventRepository.saveAndFlush(event); // its own transaction: committed before the alerts are read
            } catch (DataIntegrityViolationException e) {
                log.info("Handled event {} recorded concurrently", matchKey);
            }
        }
        apply(event);
    }

    private void apply(HandledEvent event) {
        StopReason reason = StopReason.valueOf(event.getReason());
        for (String sourceEvent : sourceEventsOf(event.getMatchKey(), reason)) {
            transactionTemplate.executeWithoutResult(tx ->
                    ladder.onHandled(alertGroups.lock(sourceEvent), reason, event.getHandledBy(), event.getHandledAt()));
        }
    }

    private Iterable<String> sourceEventsOf(String matchKey, StopReason reason) {
        if (reason == StopReason.EMERGENCY_RESOLVED) return List.of(matchKey);
        if (reason == StopReason.PATIENT_DISCHARGED) {
            UUID patient = UUID.fromString(matchKey.substring(DISCHARGED.length()));
            return alertRepository.findUnresolvedSourceEventIdsByPatient(patient, OVERDUE).stream()
                    .map(AlertGroup::sourceEventOf).collect(Collectors.toCollection(java.util.TreeSet::new));
        }
        List<AlertType> types = reason == StopReason.TASK_COMPLETED ? List.of(AlertType.TASK_OVERDUE)
                : List.of(AlertType.MEDICATION_OVERDUE, AlertType.TASK_OVERDUE);
        UUID task = UUID.fromString(matchKey.substring(matchKey.indexOf(':') + 1));
        return alertRepository.findSourceEventIdsByTask(task, types).stream()
                .map(AlertGroup::sourceEventOf).collect(Collectors.toCollection(java.util.TreeSet::new));
    }

    private static String taskKey(StopReason reason, UUID task) {
        return switch (reason) {
            case TASK_COMPLETED -> "task-completed:";
            case TASK_CANCELLED -> "task-cancelled:";
            default -> "medication-administered:";
        } + task;
    }
}
