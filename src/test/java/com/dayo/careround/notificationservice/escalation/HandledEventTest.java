package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

// Stop on resolution, at every point of the ladder and in either order of arrival.
@Timeout(30)
class HandledEventTest {

    private final LadderHarness h = new LadderHarness();

    private void resolveEmergency() {
        h.handled.emergencyResolved("emergency-resolved-1", h.doctor, h.clock.instant());
    }

    private List<UUID> resolvedIds() {
        return h.published(AlertMessage.ALERT_RESOLVED).stream().map(AlertMessage::alertId).toList();
    }

    private void nothingMoreHappens() {
        int messages = h.published.size(), escalations = h.escalationRows.size(), rows = h.alertRows.size();
        for (int i = 0; i < 4; i++) { h.tick(90); h.worker.reconcile(); }
        assertThat(h.published).hasSize(messages);
        assertThat(h.escalationRows).hasSize(escalations);
        assertThat(h.alertRows).hasSize(rows);
        assertThat(h.queue.members).isEmpty();
    }

    // --- emergency resolved ---

    @Test
    void emergencyResolvedBeforeLevel1() {
        Alert a = h.wardAlert();
        resolveEmergency();
        assertThat(resolvedIds()).containsExactly(a.getPublicId());
        assertThat(a.getEscalationStopReason()).isEqualTo("EMERGENCY_RESOLVED");
        assertThat(a.getEscalationStoppedBy()).isEqualTo(h.doctor);
        assertThat(a.getAcknowledgedAt()).isNull(); // handled is not acknowledged
        nothingMoreHappens();
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void emergencyResolvedAfterLevel1ResolvesTheCopyToo() {
        Alert a = h.wardAlert();
        h.tick(90);
        Alert copy = h.copyOf(a);
        resolveEmergency();
        assertThat(resolvedIds()).containsExactlyInAnyOrder(a.getPublicId(), copy.getPublicId());
        assertThat(h.published(AlertMessage.ALERT_RESOLVED)).extracting(AlertMessage::targetUserId)
                .containsExactlyInAnyOrder(null, h.chargeNurse); // the charge nurse hears on their own channel
        nothingMoreHappens();
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void emergencyResolvedAfterLevel2ResolvesTheEscalation() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.tick(90);
        resolveEmergency();
        Escalation e = h.escalationRows.get(0);
        assertThat(e.getStatus()).isEqualTo(EscalationStatus.RESOLVED);
        assertThat(e.getResolvedBy()).isEqualTo(h.doctor);
        assertThat(e.getResolvedAutomatically()).isTrue();
        assertThat(e.getResolutionNote()).isEqualTo("Emergency resolved");
        assertThat(a.getEscalationStopReason()).isEqualTo("EMERGENCY_RESOLVED");
        assertThat(resolvedIds()).hasSize(2);
        nothingMoreHappens();
    }

    @Test
    void anEscalationTheAdminAlreadyResolvedKeepsTheirResolution() {
        h.wardAlert();
        h.tick(90);
        h.tick(90);
        Escalation e = h.escalationRows.get(0);
        e.setStatus(EscalationStatus.RESOLVED);
        e.setResolvedBy(h.nurse);
        resolveEmergency();
        assertThat(e.getResolvedBy()).isEqualTo(h.nurse);
    }

    @Test
    void redeliveryOfTheResolvedEventAnnouncesNothingMore() {
        h.wardAlert();
        resolveEmergency();
        resolveEmergency();
        assertThat(resolvedIds()).hasSize(1);
    }

    @Test
    void resolvedAfterAnAcknowledgementAnnouncesButKeepsTheFirstReason() {
        Alert a = h.wardAlert();
        h.acknowledge(a, h.nurse);
        resolveEmergency();
        assertThat(resolvedIds()).containsExactly(a.getPublicId());
        assertThat(a.getEscalationStopReason()).isEqualTo("ACKNOWLEDGED");
        assertThat(a.getEscalationStoppedBy()).isEqualTo(h.nurse);
    }

    @Test
    void acknowledgingAfterResolvedStillWorks() {
        Alert a = h.wardAlert();
        resolveEmergency();
        h.acknowledge(a, h.nurse);
        assertThat(a.getAcknowledgedBy()).isEqualTo(h.nurse);
        assertThat(a.getEscalationStopReason()).isEqualTo("EMERGENCY_RESOLVED");
    }

    @Test
    void anotherEmergencyIsNotAffected() {
        Alert other = h.raise("emergency-declared-2", null, true, h.ward);
        resolveEmergency();
        assertThat(other.getEscalationStoppedAt()).isNull();
        h.tick(90);
        assertThat(other.levelOrZero()).isEqualTo(1);
    }

    @Test
    void aKeyThatDoesNotNameTheEpisodeStopsNothing() {
        Alert a = h.wardAlert();
        h.handled.emergencyResolved("PATIENT_EMERGENCY_RESOLVED-0-12", h.doctor, h.clock.instant());
        assertThat(a.getEscalationStoppedAt()).isNull();
        assertThat(h.handledRows).isEmpty();
    }

    // --- medication administered ---

    private Alert doctorAlert, chargeAlert;

    private void medicationOverdue() {
        doctorAlert = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        chargeAlert = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
    }

    @Test
    void medicationAdministeredResolvesBothRecipientsAlerts() {
        medicationOverdue();
        h.handled.medicationAdministered(h.task, h.nurse, h.clock.instant());
        assertThat(resolvedIds()).containsExactlyInAnyOrder(doctorAlert.getPublicId(), chargeAlert.getPublicId());
        assertThat(doctorAlert.getEscalationStopReason()).isEqualTo("MEDICATION_ADMINISTERED");
        assertThat(chargeAlert.getEscalationStoppedBy()).isEqualTo(h.nurse);
        nothingMoreHappens();
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void medicationAdministeredAfterLevel1() {
        medicationOverdue();
        chargeAlert.setTargetUserId(UUID.randomUUID()); // handed over, so level 1 is not skipped
        h.tick(90);
        h.handled.medicationAdministered(h.task, h.nurse, h.clock.instant());
        assertThat(resolvedIds()).hasSize(3); // two originals and the copy
        nothingMoreHappens();
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void medicationAdministeredAfterLevel2ResolvesTheOneEscalation() {
        medicationOverdue();
        h.tick(90);
        h.handled.medicationAdministered(h.task, h.nurse, h.clock.instant());
        assertThat(h.escalationRows).hasSize(1);
        assertThat(h.escalationRows.get(0).getStatus()).isEqualTo(EscalationStatus.RESOLVED);
        assertThat(h.escalationRows.get(0).getResolutionNote()).isEqualTo("Medication administered");
        nothingMoreHappens();
    }

    @Test
    void theInfoAlertAboutTheSameTaskIsNotResolved() {
        Alert info = h.raise("medication-administered-1", h.doctor, false, h.ward);
        h.handled.medicationAdministered(h.task, h.nurse, h.clock.instant());
        assertThat(info.getResolvedAt()).isNull();
        assertThat(h.published).isEmpty();
    }

    @Test
    void medicationAdministeredAlsoStopsATaskOverdueAlertOfThatTask() {
        Alert a = h.raise("task-overdue-1", null, true, h.ward); // medication details were attached after the deadline
        h.handled.medicationAdministered(h.task, h.nurse, h.clock.instant());
        assertThat(a.getEscalationStopReason()).isEqualTo("MEDICATION_ADMINISTERED");
    }

    @Test
    void anotherTasksAlertIsNotAffected() {
        medicationOverdue();
        h.handled.medicationAdministered(UUID.randomUUID(), h.nurse, h.clock.instant());
        h.handled.medicationAdministered(null, h.nurse, h.clock.instant());
        assertThat(doctorAlert.getEscalationStoppedAt()).isNull();
        assertThat(h.published).isEmpty();
    }

    // --- task completed ---

    @Test
    void taskCompletedBeforeLevel1() {
        Alert a = h.raise("task-overdue-1", null, true, h.ward);
        h.handled.taskCompleted(h.task, h.nurse, h.clock.instant());
        assertThat(a.getEscalationStopReason()).isEqualTo("TASK_COMPLETED");
        assertThat(resolvedIds()).containsExactly(a.getPublicId());
        nothingMoreHappens();
    }

    @Test
    void taskCompletedAfterLevel1() {
        h.raise("task-overdue-1", null, true, h.ward);
        h.tick(90);
        h.handled.taskCompleted(h.task, h.nurse, h.clock.instant());
        assertThat(resolvedIds()).hasSize(2);
        nothingMoreHappens();
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void taskCompletedAfterLevel2() {
        h.raise("task-overdue-1", null, true, h.ward);
        h.tick(90);
        h.tick(90);
        h.handled.taskCompleted(h.task, h.nurse, h.clock.instant());
        assertThat(h.escalationRows.get(0).getStatus()).isEqualTo(EscalationStatus.RESOLVED);
        assertThat(h.escalationRows.get(0).getResolutionNote()).isEqualTo("Task completed");
        nothingMoreHappens();
    }

    @Test
    void taskCompletedDoesNotStopAMedicationOverdueAlert() {
        medicationOverdue();
        h.handled.taskCompleted(h.task, h.nurse, h.clock.instant());
        assertThat(doctorAlert.getEscalationStoppedAt()).isNull(); // MEDICATION_ADMINISTERED does that
    }

    // --- task cancelled ---

    @Test
    void cancellingATaskStopsAndResolvesItsAlertsAtEveryLevel() {
        for (int level = 0; level <= 2; level++) {
            LadderHarness l = new LadderHarness();
            Alert a = l.raise(level == 1 ? "medication-overdue-1" : "task-overdue-1", null, true, l.ward);
            for (int i = 0; i < level; i++) l.tick(90);
            assertThat(a.levelOrZero()).isEqualTo(level);

            l.handled.taskCancelled(l.task, l.doctor, l.clock.instant());

            assertThat(a.getEscalationStopReason()).isEqualTo("TASK_CANCELLED");
            assertThat(l.published("ALERT_RESOLVED")).hasSize(l.alertRows.size());
            assertThat(l.escalationRows).allMatch(e -> e.getStatus() == EscalationStatus.RESOLVED);
            int announced = l.published.size();
            l.handled.taskCancelled(l.task, l.doctor, l.clock.instant()); // redelivery
            l.tick(90);
            l.tick(90);
            assertThat(l.published).hasSize(announced);
        }
    }

    @Test
    void aCancellationConsumedBeforeTheAlertResolvesItWhenItIsRaised() {
        h.handled.taskCancelled(h.task, h.doctor, h.clock.instant());
        Alert a = h.raise("task-overdue-1", null, true, h.ward);
        h.handled.applyToRaised("task-overdue-1", h.task, h.patient);
        assertThat(a.getEscalationStopReason()).isEqualTo("TASK_CANCELLED");
        assertThat(a.getResolvedAt()).isNotNull();
    }

    // --- the handled event is consumed before the alert exists ---

    @Test
    void emergencyResolvedConsumedFirst() {
        resolveEmergency();
        Alert a = h.wardAlert();
        h.handled.applyToRaised("emergency-declared-1", null);
        assertThat(a.getEscalationStopReason()).isEqualTo("EMERGENCY_RESOLVED");
        assertThat(resolvedIds()).containsExactly(a.getPublicId());
        nothingMoreHappens();
    }

    @Test
    void medicationAdministeredConsumedFirst() {
        h.handled.medicationAdministered(h.task, h.nurse, h.clock.instant());
        medicationOverdue();
        h.handled.applyToRaised("medication-overdue-1", h.task);
        assertThat(resolvedIds()).hasSize(2);
        nothingMoreHappens();
    }

    @Test
    void taskCompletedConsumedFirst() {
        h.handled.taskCompleted(h.task, h.nurse, h.clock.instant());
        Alert a = h.raise("task-overdue-1", null, true, h.ward);
        h.handled.applyToRaised("task-overdue-1", h.task);
        assertThat(a.getEscalationStopReason()).isEqualTo("TASK_COMPLETED");
    }

    @Test
    void handledBetweenTheTwoRecipientsAlerts() {
        doctorAlert = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        h.handled.medicationAdministered(h.task, h.nurse, h.clock.instant());
        chargeAlert = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        h.handled.applyToRaised("medication-overdue-1", h.task);
        assertThat(resolvedIds()).containsExactly(doctorAlert.getPublicId(), chargeAlert.getPublicId());
        nothingMoreHappens();
    }

    @Test
    void nothingHandledLeavesARaisedAlertAlone() {
        Alert a = h.wardAlert();
        h.handled.applyToRaised("emergency-declared-1", null);
        assertThat(a.getEscalationStoppedAt()).isNull();
    }

    // --- patient discharged (Phase 10c) ---

    private void discharge() {
        h.handled.patientDischarged(h.patient, h.doctor, h.clock.instant());
    }

    @Test
    void dischargeStopsEveryOverdueLadderOfThePatientAtLevel0AndLevel1() {
        Alert level1 = h.raise("medication-overdue-1", null, true, h.ward);
        h.tick(90);
        Alert copy = h.copyOf(level1);
        Alert level0 = h.raise("task-overdue-1", null, true, h.ward);

        discharge();

        assertThat(level1.getEscalationStopReason()).isEqualTo("PATIENT_DISCHARGED");
        assertThat(level0.getEscalationStopReason()).isEqualTo("PATIENT_DISCHARGED");
        assertThat(level1.getEscalationStoppedBy()).isEqualTo(h.doctor);
        assertThat(resolvedIds()).containsExactlyInAnyOrder(level1.getPublicId(), copy.getPublicId(), level0.getPublicId());
        nothingMoreHappens(); // no level-2 step later
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void dischargeAfterLevel2ResolvesTheAutomaticEscalation() {
        h.raise("task-overdue-1", null, true, h.ward);
        h.tick(90);
        h.tick(90);
        assertThat(h.escalationRows).hasSize(1);

        discharge();

        Escalation e = h.escalationRows.get(0);
        assertThat(e.getStatus()).isEqualTo(EscalationStatus.RESOLVED);
        assertThat(e.getResolvedAutomatically()).isTrue();
        assertThat(e.getResolutionNote()).isEqualTo("Patient discharged");
        nothingMoreHappens();
    }

    @Test
    void anotherPatientsAlertsAreLeftAlone() {
        Alert other = h.raise("task-overdue-2", null, true, h.ward);
        other.setPatientId(UUID.randomUUID());
        discharge();
        assertThat(other.getEscalationStoppedAt()).isNull();
        assertThat(resolvedIds()).isEmpty();
    }

    @Test
    void aRedeliveredDischargeChangesNothing() {
        h.raise("task-overdue-1", null, true, h.ward);
        discharge();
        int messages = h.published.size();
        discharge();
        assertThat(h.published).hasSize(messages);
        assertThat(h.handledRows).hasSize(1);
    }

    @Test
    void anOverdueAlertRaisedAfterTheDischargeIsResolvedOnRaise() {
        discharge();
        h.tick(5); // the task went overdue before care-task consumed the discharge and cancelled it
        Alert a = h.raise("task-overdue-1", null, true, h.ward);
        h.handled.applyToRaised("task-overdue-1", h.task, h.patient);
        assertThat(a.getEscalationStopReason()).isEqualTo("PATIENT_DISCHARGED");
        assertThat(resolvedIds()).containsExactly(a.getPublicId());
        nothingMoreHappens();
    }

    // An emergency declared while the discharge was being committed is still active: the discharge must not silence it.
    @Test
    void anEmergencyIsNeverSilencedByADischargeOrItsRedelivery() {
        Alert emergency = h.wardAlert();
        discharge();
        h.tick(90);
        discharge(); // redelivered while the ladder is running

        assertThat(emergency.getEscalationStoppedAt()).isNull();
        assertThat(emergency.getResolvedAt()).isNull();
        assertThat(resolvedIds()).isEmpty();
        h.tick(90);
        assertThat(h.escalationRows).hasSize(1); // it reached the admins

        h.handled.emergencyResolved("emergency-resolved-1", h.doctor, h.clock.instant());
        assertThat(emergency.getEscalationStopReason()).isEqualTo("EMERGENCY_RESOLVED");
    }

    // --- races ---

    private static void race(Runnable... actions) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(actions.length);
        try {
            CyclicBarrier start = new CyclicBarrier(actions.length);
            List<Callable<Void>> calls = new java.util.ArrayList<>();
            for (Runnable r : actions) calls.add(() -> { start.await(); r.run(); return null; });
            for (Future<Void> f : pool.invokeAll(calls)) f.get();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void raisingAndHandlingAtTheSameTimeAlwaysResolvesOnce() throws Exception {
        for (int i = 0; i < 200; i++) {
            LadderHarness r = new LadderHarness();
            race(() -> { r.wardAlert(); r.handled.applyToRaised("emergency-declared-1", null); },
                    () -> r.handled.emergencyResolved("emergency-resolved-1", r.doctor, r.clock.instant()));
            assertThat(r.published(AlertMessage.ALERT_RESOLVED)).hasSize(1);
            assertThat(r.alertRows.values()).allMatch(a -> a.getEscalationStoppedAt() != null);
        }
    }

    @Test
    void handlingWhileEachStepFiresNeverLeavesAnOpenEscalationOrAnUnresolvedCopy() throws Exception {
        for (int i = 0; i < 100; i++) {
            LadderHarness r = new LadderHarness();
            r.wardAlert();
            r.clock.plusSeconds(90);
            if (i % 2 == 0) { r.worker.poll(); r.clock.plusSeconds(90); } // race level 2 or level 1
            race(r.worker::poll, () -> r.handled.emergencyResolved("emergency-resolved-1", r.doctor, r.clock.instant()));
            assertThat(r.escalationRows).allMatch(e -> e.getStatus() == EscalationStatus.RESOLVED);
            assertThat(r.alertRows.values()).allMatch(a -> a.getResolvedAt() != null);
        }
    }
}
