package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.enums.EscalationState;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.security.CareRoundPrincipal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

// Acknowledge both ways; one ladder and one escalation per source event.
@Timeout(30)
class EventGroupTest {

    private final LadderHarness h = new LadderHarness();

    @ParameterizedTest
    @CsvSource({"emergency-declared-1, emergency-declared-1", "emergency-declared-1:escalation-1, emergency-declared-1",
            "medication-overdue-1:doctor, medication-overdue-1", "medication-overdue-1:charge, medication-overdue-1",
            "medication-overdue-1:doctor:escalation-1, medication-overdue-1", "task-overdue-1, task-overdue-1"})
    void sourceEventDropsTheSuffixes(String id, String event) {
        assertThat(AlertGroup.sourceEventOf(id)).isEqualTo(event);
        assertThat(AlertGroup.memberKeys(event)).contains(id);
    }

    // --- what the admins are told once an event had reached them ---

    @Test
    void theAdminsAreToldOnceAndUnderTheIdTheyKnowWhoeverAcknowledges() {
        for (String by : new String[]{":doctor", ":charge"}) {
            LadderHarness l = new LadderHarness();
            Alert doctor = l.raise("medication-overdue-1:doctor", l.doctor, true, l.ward);
            Alert charge = l.raise("medication-overdue-1:charge", l.chargeNurse, true, l.ward);
            l.tick(90); // the charge nurse is a recipient already: straight to the admins
            AlertMessage escalated = l.published(AlertMessage.ALERT_ESCALATED).get(0);

            l.acknowledge(by.equals(":doctor") ? doctor : charge, by.equals(":doctor") ? l.doctor : l.chargeNurse);
            assertThat(l.published(AlertMessage.ALERT_ACKNOWLEDGED)).extracting(AlertMessage::escalatedAlertId)
                    .containsExactly(escalated.alertId());
            l.acknowledge(by.equals(":doctor") ? charge : doctor, by.equals(":doctor") ? l.chargeNurse : l.doctor);
            assertThat(l.published(AlertMessage.ALERT_ACKNOWLEDGED)).extracting(AlertMessage::escalatedAlertId)
                    .containsExactly(escalated.alertId(), null);

            l.handled.taskCancelled(l.task, l.doctor, l.clock.instant());
            assertThat(l.published(AlertMessage.ALERT_RESOLVED)).hasSize(2).extracting(AlertMessage::escalatedAlertId)
                    .containsExactlyInAnyOrder(escalated.alertId(), null);
        }
    }

    @Test
    void acknowledgingTheCopyOfALevelTwoAlertClosesItOnceForTheAdmins() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.tick(90);
        h.acknowledge(h.copyOf(a), h.chargeNurse);
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).extracting(AlertMessage::escalatedAlertId)
                .containsExactlyInAnyOrder(a.getPublicId(), null);
    }

    @Test
    void anEventThatNeverReachedTheAdminsTellsThemNothing() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.acknowledge(a, h.nurse);
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).hasSize(2).extracting(AlertMessage::escalatedAlertId).containsOnlyNulls();
    }

    // --- acknowledge both ways ---

    @Test
    void acknowledgingTheCopyAcknowledgesTheOriginalAndAnnouncesBoth() {
        Alert a = h.wardAlert();
        h.tick(90);
        Alert copy = h.copyOf(a);
        h.acknowledge(copy, h.chargeNurse);
        assertThat(a.getAcknowledgedBy()).isEqualTo(h.chargeNurse);
        assertThat(a.getAcknowledgedAt()).isEqualTo(copy.getAcknowledgedAt());
        assertThat(a.getEscalationState()).isEqualTo(EscalationState.ACKNOWLEDGE);
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).extracting(AlertMessage::alertId)
                .containsExactlyInAnyOrder(copy.getPublicId(), a.getPublicId());
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).extracting(AlertMessage::targetUserId)
                .containsExactlyInAnyOrder(h.chargeNurse, null); // one to the personal channel, one to the ward
    }

    @Test
    void acknowledgingTheOriginalAcknowledgesTheCopyAndAnnouncesBoth() {
        Alert a = h.wardAlert();
        h.tick(90);
        Alert copy = h.copyOf(a);
        h.acknowledge(a, h.nurse);
        assertThat(copy.getAcknowledgedBy()).isEqualTo(h.nurse);
        assertThat(copy.getEscalationState()).isEqualTo(EscalationState.ACKNOWLEDGE);
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).hasSize(2);
    }

    @Test
    void repeatsInEitherDirectionKeepTheFirstAcknowledgementAndAnnounceNothing() {
        Alert a = h.wardAlert();
        h.tick(90);
        Alert copy = h.copyOf(a);
        h.acknowledge(a, h.nurse);
        h.acknowledge(copy, h.chargeNurse);
        h.acknowledge(a, UUID.randomUUID());
        assertThat(a.getAcknowledgedBy()).isEqualTo(h.nurse);
        assertThat(copy.getAcknowledgedBy()).isEqualTo(h.nurse);
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).hasSize(2);
    }

    @Test
    void acknowledgingTheCopyKeepsAnOriginalAlreadyAcknowledged() {
        Alert a = h.wardAlert();
        h.tick(90);
        a.setAcknowledgedBy(h.doctor);
        a.setAcknowledgedAt(h.clock.instant());
        h.acknowledge(h.copyOf(a), h.chargeNurse);
        assertThat(a.getAcknowledgedBy()).isEqualTo(h.doctor);
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).hasSize(1);
    }

    @Test
    void anAdminAcknowledgingTheWardOriginalIsRecordedOnTheTargetedCopyOnly() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.acknowledge(a, new CareRoundPrincipal(UUID.randomUUID(), "ADMIN", null, null));
        assertThat(h.copyOf(a).getAcknowledgedAsAdmin()).isTrue();
        assertThat(a.getAcknowledgedAsAdmin()).isNull();
    }

    // --- one escalation per source event ---

    private Alert doctorAlert, chargeAlert;

    private void medicationOverdue() {
        doctorAlert = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        chargeAlert = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
    }

    @Test
    void twoRecipientsMakeOneEscalation() {
        medicationOverdue();
        h.tick(90);
        for (int i = 0; i < 3; i++) { h.tick(90); h.worker.reconcile(); }
        assertThat(h.escalationRows).hasSize(1);
        assertThat(h.escalationRows.get(0).getSourceEvent()).isEqualTo("medication-overdue-1");
        assertThat(h.published(AlertMessage.ALERT_ESCALATED)).hasSize(1);
        assertThat(h.published(AlertMessage.ALERT_ESCALATED).get(0).eventId()).isEqualTo("medication-overdue-1:escalation-2");
        assertThat(doctorAlert.levelOrZero()).isEqualTo(2);
        assertThat(chargeAlert.levelOrZero()).isEqualTo(2);
        assertThat(h.queue.members).isEmpty();
    }

    @Test
    void twoRecipientsClimbTogetherThroughLevel1() {
        medicationOverdue();
        chargeAlert.setTargetUserId(UUID.randomUUID()); // charge has been handed over since
        h.tick(90);
        h.tick(90);
        assertThat(h.published(AlertMessage.ALERT_RAISED)).hasSize(1);
        assertThat(h.escalationRows).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource({"true", "false"})
    void eitherRecipientStopsTheEventButTheSiblingIsNotAcknowledged(boolean doctorAcks) {
        medicationOverdue();
        Alert acked = doctorAcks ? doctorAlert : chargeAlert, sibling = doctorAcks ? chargeAlert : doctorAlert;
        h.acknowledge(acked, acked.getTargetUserId());
        h.tick(500);
        h.worker.reconcile();
        assertThat(h.escalationRows).isEmpty();
        assertThat(sibling.getAcknowledgedAt()).isNull();
        assertThat(sibling.getEscalationState()).isEqualTo(EscalationState.PENDING);
        assertThat(sibling.getEscalationStopReason()).isEqualTo("ACKNOWLEDGED");
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).extracting(AlertMessage::alertId).containsExactly(acked.getPublicId());
        h.acknowledge(sibling, sibling.getTargetUserId()); // it can still be acknowledged
        assertThat(sibling.getAcknowledgedBy()).isEqualTo(sibling.getTargetUserId());
        assertThat(sibling.getEscalationStoppedBy()).isEqualTo(acked.getTargetUserId()); // the first stop stays
    }

    @Test
    void aCopyAcknowledgesItsOriginalButNotTheSibling() {
        medicationOverdue();
        chargeAlert.setTargetUserId(UUID.randomUUID());
        h.tick(90);
        h.acknowledge(h.copyOf(doctorAlert), h.chargeNurse);
        assertThat(doctorAlert.getAcknowledgedAt()).isNotNull();
        assertThat(chargeAlert.getAcknowledgedAt()).isNull();
        h.tick(500);
        assertThat(h.escalationRows).isEmpty();
    }

    @Test
    void eitherRecipientResolvesTheOneEscalation() {
        medicationOverdue();
        h.tick(90);
        h.acknowledge(chargeAlert, h.chargeNurse);
        Escalation e = h.escalationRows.get(0);
        assertThat(e.getStatus()).isEqualTo(EscalationStatus.RESOLVED);
        assertThat(e.getResolvedBy()).isEqualTo(h.chargeNurse);
    }

    @Test
    void aSiblingRaisedAfterTheEventWasStoppedDoesNotEscalate() {
        doctorAlert = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        h.acknowledge(doctorAlert, h.doctor);
        chargeAlert = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        h.tick(90);
        assertThat(h.escalationRows).isEmpty();
        assertThat(chargeAlert.getEscalationStoppedBy()).isEqualTo(h.doctor);
        assertThat(h.ladder.openLadders(h.clock.instant())).isEmpty();
    }

    @Test
    void aSiblingRaisedAfterLevel2MakesNoSecondEscalation() {
        doctorAlert = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        when(h.charge.activeChargeNurse(h.ward)).thenReturn(Optional.empty());
        h.tick(90);
        chargeAlert = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        h.tick(90);
        h.tick(90);
        assertThat(h.escalationRows).hasSize(1);
        assertThat(chargeAlert.levelOrZero()).isEqualTo(2);
        assertThat(h.published(AlertMessage.ALERT_RAISED)).isEmpty();
    }

    @Test
    void aSiblingRaisedLongAfterLevel2IsClosedDespiteTheBackfillGuard() {
        doctorAlert = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        when(h.charge.activeChargeNurse(h.ward)).thenReturn(Optional.empty());
        h.tick(90);
        h.tick(3 * 3600);
        chargeAlert = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        h.tick(90); // the lead is now past the guard; the sibling must not stay open behind it
        assertThat(chargeAlert.levelOrZero()).isEqualTo(2);
        assertThat(h.ladder.openLadders(h.clock.instant())).isEmpty();
        assertThat(h.escalationRows).hasSize(1);
    }

    @Test
    void aSiblingAcknowledgedBeforeStopsWereRecordedStillStopsTheEvent() {
        medicationOverdue();
        doctorAlert.setAcknowledgedAt(h.clock.instant());
        doctorAlert.setAcknowledgedBy(h.doctor);
        h.tick(90);
        assertThat(h.escalationRows).isEmpty();
        assertThat(chargeAlert.getEscalationStoppedBy()).isEqualTo(h.doctor);
    }

    @Test
    void differentEventsEscalateSeparately() {
        h.raise("emergency-declared-1", null, true, null);
        h.raise("emergency-declared-2", null, true, null);
        h.tick(90);
        assertThat(h.escalationRows).hasSize(2);
    }
}
