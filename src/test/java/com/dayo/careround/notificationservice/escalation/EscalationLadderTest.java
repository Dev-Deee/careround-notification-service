package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.enums.AlertSeverity;
import com.dayo.careround.notificationservice.data.models.enums.EscalationState;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@Timeout(30)
class EscalationLadderTest {

    private final LadderHarness h = new LadderHarness();

    // --- transitions ---

    @Test
    void nothingHappensBeforeTheFirstWindowEnds() {
        Alert a = h.wardAlert();
        h.tick(89);
        assertThat(a.levelOrZero()).isZero();
        assertThat(a.getEscalationState()).isEqualTo(EscalationState.PENDING);
        assertThat(h.published).isEmpty();
    }

    @Test
    void level1CopiesTheAlertToTheChargeNurse() {
        Alert a = h.wardAlert();
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(1);
        assertThat(a.getEscalationState()).isEqualTo(EscalationState.ESCALATED);
        Alert copy = h.copyOf(a);
        assertThat(copy.getSourceEventId()).isEqualTo("emergency-declared-1:escalation-1");
        assertThat(copy.getTargetUserId()).isEqualTo(h.chargeNurse);
        assertThat(copy.getType()).isEqualTo(a.getType());
        assertThat(copy.getSeverity()).isEqualTo(AlertSeverity.CRITICAL);
        assertThat(copy.getRequiresAck()).isTrue();
        assertThat(copy.levelOrZero()).isEqualTo(1);
        List<AlertMessage> raised = h.published(AlertMessage.ALERT_RAISED);
        assertThat(raised).hasSize(1);
        assertThat(raised.get(0).targetUserId()).isEqualTo(h.chargeNurse);
        assertThat(raised.get(0).escalationLevel()).isEqualTo(1);
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void level2GoesToTheAdminsAfterTheSecondWindow() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.tick(89);
        assertThat(a.levelOrZero()).isEqualTo(1);
        h.tick(1);
        assertThat(a.levelOrZero()).isEqualTo(2);
        assertThat(h.escalationRows).hasSize(1);
        Escalation e = h.escalationRows.get(0);
        assertThat(e.getStatus()).isEqualTo(EscalationStatus.OPEN);
        assertThat(e.getAlertPublicId()).isEqualTo(a.getPublicId());
        assertThat(e.getRaisedBy()).isEqualTo(Escalation.SYSTEM);
        assertThat(e.getAutomatic()).isTrue();
        AlertMessage m = h.published(AlertMessage.ALERT_ESCALATED).get(0);
        assertThat(m.escalationLevel()).isEqualTo(2);
        assertThat(m.targetUserId()).isNull();
        assertThat(m.alertId()).isEqualTo(a.getPublicId());
        assertThat(m.schemaVersion()).isEqualTo(1);
    }

    @Test
    void theLadderEndsAtLevel2AndTheCopyHasNoLadderOfItsOwn() {
        h.wardAlert();
        h.tick(90);
        h.tick(90);
        int messages = h.published.size();
        for (int i = 0; i < 5; i++) { h.tick(90); h.worker.reconcile(); }
        assertThat(h.published).hasSize(messages);
        assertThat(h.escalationRows).hasSize(1);
        assertThat(h.alertRows).hasSize(2);
        assertThat(h.queue.members).isEmpty();
    }

    @Test
    void alertsThatNeedNoAckNeverEscalate() {
        Alert a = h.raise("medication-administered-1", h.doctor, false, h.ward);
        assertThat(h.queue.members).isEmpty();
        h.tick(1000);
        h.worker.reconcile();
        assertThat(a.levelOrZero()).isZero();
        assertThat(h.published).isEmpty();
    }

    // --- skip rules ---

    @Test
    void chargeNursesOwnAlertSkipsToLevel2() {
        Alert a = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(2);
        assertThat(h.published(AlertMessage.ALERT_RAISED)).isEmpty();
    }

    @Test
    void prescribersAlertSkipsWhenTheChargeNurseAlreadyHasTheSiblingAlert() {
        Alert doctorAlert = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        h.tick(90);
        assertThat(doctorAlert.levelOrZero()).isEqualTo(2);
        assertThat(h.published(AlertMessage.ALERT_RAISED)).isEmpty();
    }

    @Test
    void aNewChargeNurseAfterAHandoverGetsOneCopyForTheEvent() {
        Alert doctorAlert = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        Alert previous = h.raise("medication-overdue-1:charge", UUID.randomUUID(), true, h.ward); // the previous holder's
        h.tick(90);
        assertThat(doctorAlert.levelOrZero()).isEqualTo(1);
        assertThat(previous.levelOrZero()).isEqualTo(1);
        assertThat(h.published(AlertMessage.ALERT_RAISED)).hasSize(1);
        h.worker.poll();
        h.worker.reconcile();
        assertThat(h.escalationRows).isEmpty(); // the sibling does not rush the event to the admins
        assertThat(h.copyOf(doctorAlert).getTargetUserId()).isEqualTo(h.chargeNurse);
    }

    @Test
    void noChargeHolderSkipsToLevel2() {
        when(h.charge.activeChargeNurse(h.ward)).thenReturn(Optional.empty());
        Alert a = h.wardAlert();
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(2);
        assertThat(h.escalationRows).hasSize(1);
    }

    @Test
    void unknownWardSkipsToLevel2WithoutALookup() {
        Alert a = h.raise("emergency-declared-2", null, true, null);
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(2);
        verify(h.charge, never()).activeChargeNurse(any());
    }

    // --- acknowledgement stops the ladder ---

    @Test
    void ackAtLevel0StopsTheLadder() {
        Alert a = h.wardAlert();
        h.acknowledge(a, h.nurse);
        assertThat(h.queue.members).isEmpty();
        h.tick(500);
        h.worker.reconcile();
        assertThat(h.published).extracting(AlertMessage::kind).containsExactly("ALERT_ACKNOWLEDGED");
        assertThat(h.escalationRows).isEmpty();
        assertThat(a.getEscalationStoppedBy()).isEqualTo(h.nurse);
    }

    @Test
    void ackOfTheOriginalAtLevel1StopsTheLadder() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.acknowledge(a, h.nurse);
        h.tick(500);
        h.worker.reconcile();
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void ackOfTheLevel1CopyStopsTheOriginalsLadder() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.acknowledge(h.copyOf(a), h.chargeNurse);
        h.tick(500);
        h.worker.reconcile();
        assertThat(h.escalationRows).isEmpty();
        assertThat(a.levelOrZero()).isEqualTo(1);
        assertThat(a.getEscalationStoppedBy()).isEqualTo(h.chargeNurse);
        assertThat(a.getEscalationStopReason()).isEqualTo("ACKNOWLEDGED");
    }

    @Test
    void ackAfterLevel2ResolvesTheAutomaticEscalationWithTheActor() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.tick(90);
        h.acknowledge(h.copyOf(a), h.chargeNurse);
        Escalation e = h.escalationRows.get(0);
        assertThat(e.getStatus()).isEqualTo(EscalationStatus.RESOLVED);
        assertThat(e.getResolvedBy()).isEqualTo(h.chargeNurse);
        assertThat(e.getResolvedAutomatically()).isTrue();
        assertThat(e.getResolvedAt()).isEqualTo(h.clock.instant());
    }

    @Test
    void ackLeavesManualEscalationsOfTheSameAlertOpen() {
        Alert a = h.wardAlert();
        Escalation manual = new Escalation();
        manual.setAlertPublicId(a.getPublicId());
        h.escalationRows.add(manual);
        h.acknowledge(a, h.nurse);
        assertThat(manual.getStatus()).isEqualTo(EscalationStatus.OPEN);
    }

    // --- exactly once ---

    @Test
    void aStaleOrDuplicateQueueEntryDoesNotSkipTheWindow() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.queue.schedule(a.getPublicId(), h.clock.instant()); // e.g. reconciliation re-added the old entry
        h.worker.poll();
        assertThat(a.levelOrZero()).isEqualTo(1);
        assertThat(h.queue.members).containsEntry(a.getPublicId(), a.getNextEscalationAt());
    }

    @Test
    void anExistingLevel1CopyIsNotCreatedOrPublishedAgain() {
        Alert a = h.wardAlert();
        Alert copy = new Alert();
        copy.setSourceEventId(a.getSourceEventId() + ":escalation-1");
        copy.setEscalatedFrom(a.getPublicId());
        h.alertRows.put(copy.getPublicId(), copy);
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(1);
        assertThat(h.alertRows).hasSize(2);
        assertThat(h.published).isEmpty();
    }

    @Test
    void anExistingAutomaticEscalationIsNotCreatedOrPublishedAgain() {
        Alert a = h.wardAlert();
        a.setEscalationLevel(1);
        Escalation e = new Escalation();
        e.setAutomatic(true);
        e.setSourceEvent(a.getSourceEventId());
        h.escalationRows.add(e);
        h.tick(90);
        assertThat(h.escalationRows).hasSize(1);
        assertThat(h.published).isEmpty();
    }

    private void race(Runnable... actions) throws Exception {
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
    void twoWorkersTakeEachStepOnce() throws Exception {
        EscalationWorker other = new EscalationWorker(h.queue, h.ladder, h.timer, h.properties, h.clock);
        for (int i = 0; i < 50; i++) h.raise("emergency-declared-" + i, null, true, h.ward);
        h.clock.plusSeconds(90);
        race(h.worker::poll, other::poll);
        assertThat(h.published(AlertMessage.ALERT_RAISED)).hasSize(50);
        h.clock.plusSeconds(90);
        race(h.worker::poll, other::poll);
        assertThat(h.published(AlertMessage.ALERT_ESCALATED)).hasSize(50);
        assertThat(h.escalationRows).hasSize(50);
    }

    @Test
    void twoReconciliationsAndAPollTakeEachStepOnce() throws Exception {
        for (int i = 0; i < 50; i++) h.raise("emergency-declared-" + i, null, true, h.ward);
        h.clock.plusSeconds(90);
        race(h.worker::reconcile, h.worker::reconcile, h.worker::poll);
        assertThat(h.published(AlertMessage.ALERT_RAISED)).hasSize(50);
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void ackRacingLevel2NeverLeavesAnOpenEscalation() throws Exception {
        for (int i = 0; i < 50; i++) {
            LadderHarness r = new LadderHarness();
            Alert a = r.wardAlert();
            r.tick(90);
            Alert copy = r.copyOf(a);
            r.clock.plusSeconds(90);
            race(r.worker::poll, () -> r.acknowledge(copy, r.chargeNurse));
            assertThat(r.escalationRows).allMatch(e -> e.getStatus() == EscalationStatus.RESOLVED);
        }
    }

    // --- failures, reconciliation, backfill guard ---

    @Test
    void aFailedStepIsRetriedAfterTheBackoff() {
        Alert a = h.wardAlert();
        when(h.charge.activeChargeNurse(h.ward)).thenThrow(new IllegalStateException("boom")).thenReturn(Optional.of(h.chargeNurse));
        h.tick(90);
        assertThat(a.levelOrZero()).isZero();
        h.tick(29);
        assertThat(a.levelOrZero()).isZero();
        h.tick(1);
        assertThat(a.levelOrZero()).isEqualTo(1);
    }

    @Test
    void redisDownDoesNotStopAnAlertBeingRaisedAndReconciliationQueuesItLater() {
        h.queue.down = true;
        Alert a = h.wardAlert();
        h.worker.poll(); // only a WARN
        h.queue.down = false;
        h.worker.reconcile();
        assertThat(h.queue.members).containsEntry(a.getPublicId(), LadderHarness.T0.plusSeconds(90));
    }

    @Test
    void reconciliationAdvancesOverdueAlertsWhileRedisIsStillDown() {
        h.queue.down = true;
        Alert a = h.wardAlert();
        h.clock.plusSeconds(90);
        h.worker.reconcile();
        assertThat(a.levelOrZero()).isEqualTo(1);
        h.clock.plusSeconds(90);
        h.worker.reconcile();
        assertThat(a.levelOrZero()).isEqualTo(2);
    }

    @Test
    void withRedisDownBothLevelsGoOutOnTimeAndOnceAndNothingRepeatsWhenItReturns() {
        h.queue.down = true;
        Alert a = h.wardAlert();
        for (int i = 0; i < 60; i++) h.tick(2); // polls only, no reconciliation: 120 s
        assertThat(a.levelOrZero()).isEqualTo(1);
        for (int i = 0; i < 40; i++) h.tick(2); // 200 s: level 2 was due at 180 s plus at most one 10 s poll per step
        assertThat(a.levelOrZero()).isEqualTo(2);
        int announced = h.published.size();

        h.queue.down = false;
        for (int i = 0; i < 100; i++) h.tick(2);

        assertThat(h.published).hasSize(announced);
        assertThat(h.escalationRows).hasSize(1);
        assertThat(h.alertRows.values().stream().filter(x -> x.getEscalatedFrom() != null)).hasSize(1);
    }

    @Test
    void theDatabaseIsAskedAtMostEveryTenSecondsAndOnlyWhileRedisIsDown() {
        h.tick(2);
        h.tick(2);
        verify(h.alerts, never()).findOpenLadders(any());
        h.queue.down = true;
        for (int i = 0; i < 10; i++) h.tick(2); // 20 s
        verify(h.alerts, times(2)).findOpenLadders(any());
    }

    @Test
    void anAlertRaisedWhileRedisWasDownIsQueuedAsSoonAsItReturns() {
        h.queue.down = true;
        Alert a = h.wardAlert();
        h.tick(2);
        h.queue.down = false;
        h.tick(2);
        assertThat(h.queue.members).containsKey(a.getPublicId());
    }

    @Test
    void aFailureWhileClaimingAlsoFallsBackAndFlappingScansAtMostEveryTenSeconds() {
        Alert a = h.wardAlert();
        h.queue.claimDown = true; // due() answers, claim() fails: Redis comes and goes
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(1);
        h.tick(90);
        clearInvocations(h.alerts);
        h.queue.members.put(UUID.randomUUID(), LadderHarness.T0); // always something due
        for (int i = 0; i < 10; i++) h.tick(2); // 20 s: two scans of each kind
        verify(h.alerts, atMost(4)).findOpenLadders(any());
    }

    @Test
    void anAlertRaisedWhileRedisWasAwayBetweenTwoPollsIsQueuedByTheNextPoll() {
        h.tick(2);
        h.queue.down = true;
        Alert a = h.wardAlert();
        h.queue.down = false; // no poll ever saw Redis down
        h.tick(2);
        assertThat(h.queue.members).containsKey(a.getPublicId());
    }

    @Test
    void theRequeueIsTriedAgainWhenPostgresOrRedisFailsDuringIt() {
        h.queue.down = true;
        Alert a = h.wardAlert();
        h.tick(2);
        h.queue.down = false;
        doThrow(new IllegalStateException("postgres down")).doAnswer(i -> List.of(a)).when(h.alerts).findOpenLadders(any());
        assertThatThrownBy(() -> h.tick(2)).hasMessage("postgres down");
        assertThat(h.queue.members).isEmpty();
        h.tick(10);
        assertThat(h.queue.members).containsKey(a.getPublicId());

        h.queue.members.clear();
        h.queue.down = true;
        h.tick(12);
        h.queue.down = false;
        h.queue.scheduleDown = true; // Redis answers the poll and is gone again for the requeue
        h.tick(12);
        assertThat(h.queue.members).isEmpty();
        h.queue.scheduleDown = false;
        h.tick(12);
        assertThat(h.queue.members).containsKey(a.getPublicId());
    }

    @Test
    void aStepThatFailsDuringTheRequeueIsTriedAgainSoonNotAtTheNextReconciliation() {
        h.queue.down = true;
        Alert a = h.wardAlert();
        h.tick(2);
        h.queue.down = false;
        when(h.charge.activeChargeNurse(h.ward)).thenThrow(new IllegalStateException("boom")).thenReturn(Optional.of(h.chargeNurse));
        h.tick(90); // due by now: the requeue tries the step itself, and it fails
        assertThat(a.levelOrZero()).isZero();
        h.tick(12);
        assertThat(a.levelOrZero()).isEqualTo(1);
    }

    @Test
    void aStepThatCanNeitherRunNorBeQueuedAgainIsRepairedByTheNextPoll() {
        Alert a = h.wardAlert();
        when(h.charge.activeChargeNurse(h.ward)).thenThrow(new IllegalStateException("boom")).thenReturn(Optional.of(h.chargeNurse));
        h.queue.scheduleDown = true;
        h.tick(90); // claimed, failed, and could not be put back
        h.queue.scheduleDown = false;
        h.tick(2);
        assertThat(a.levelOrZero()).isEqualTo(1);
    }

    @Test
    void redisLosingItsDataMidLadderIsRepaired() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.queue.members.clear();
        h.worker.reconcile();
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(2);
    }

    @Test
    void restartWithAnAlertPastItsWindowEscalatesOnce() {
        Alert a = h.wardAlert();
        h.queue.members.clear();
        h.clock.plusSeconds(600);
        h.worker.reconcile();
        h.worker.reconcile();
        assertThat(a.levelOrZero()).isEqualTo(1);
        assertThat(h.published(AlertMessage.ALERT_RAISED)).hasSize(1);
    }

    @Test
    void alertsOlderThanTheGuardAreNotEscalatedByReconciliationOrPolling() {
        Alert a = h.wardAlert();
        h.clock.plusSeconds(LadderHarness.minutes(60) + 1);
        h.worker.reconcile();
        h.worker.poll(); // its queue entry is still there
        assertThat(a.levelOrZero()).isZero();
        assertThat(h.published).isEmpty();
        assertThat(h.queue.members).isEmpty();
    }

    @Test
    void anAlertExactlyAtTheGuardStillEscalates() {
        Alert a = h.wardAlert();
        h.clock.plusSeconds(LadderHarness.minutes(60));
        h.worker.reconcile();
        assertThat(a.levelOrZero()).isEqualTo(1);
    }

    @Test
    void aLadderAtLevel1IsFinishedEvenWhenItsNextStepIsFarPastTheGuard() {
        Alert a = h.wardAlert();
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(1);
        h.clock.plusSeconds(LadderHarness.minutes(120)); // the service was down two hours
        h.worker.reconcile();
        assertThat(a.levelOrZero()).isEqualTo(2);
        assertThat(h.escalationRows).hasSize(1);
    }

    @Test
    void aLadderAlreadyAtLevel1IsFinishedEvenIfTheAlertTurnedOldMeanwhile() {
        Alert a = h.wardAlert();
        h.queue.members.clear();
        h.clock.plusSeconds(LadderHarness.minutes(59));
        h.worker.reconcile();
        h.queue.members.clear();
        h.clock.plusSeconds(90);
        h.worker.reconcile();
        assertThat(a.levelOrZero()).isEqualTo(2);
    }

    @Test
    void rowsFromBeforeTheLadderUseTheirCreationTime() {
        Alert a = h.wardAlert();
        h.queue.members.clear();
        a.setEscalationLevel(null);
        a.setNextEscalationAt(null);
        a.setRequiresAck(null);
        h.worker.reconcile();
        assertThat(h.queue.members).containsEntry(a.getPublicId(), LadderHarness.T0.plusSeconds(90));
        h.tick(90);
        assertThat(a.levelOrZero()).isEqualTo(1);
    }
}
