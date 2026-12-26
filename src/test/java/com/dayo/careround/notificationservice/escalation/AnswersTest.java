package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.security.CareRoundPrincipal;
import org.junit.jupiter.api.Test;
import org.springframework.security.access.AccessDeniedException;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

/** Who has answered: an administrator does not answer for the ward, and a charge nurse who went home does not keep its alerts. */
class AnswersTest {

    private final LadderHarness h = new LadderHarness();
    private final CareRoundPrincipal admin = new CareRoundPrincipal(UUID.randomUUID(), "ADMIN", null, null);

    @Test
    void anAdminsAnswerStopsTheClimbButTheWardGoesOnRinging() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.tick(90); // at the administrators
        h.acknowledge(a, admin);
        assertThat(a.getAdminAnsweredBy()).isEqualTo(admin.userId());
        assertThat(a.getAcknowledgedAt()).isNull();
        assertThat(h.copyOf(a).getAcknowledgedAt()).isNull();
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).isEmpty();
        assertThat(h.published(AlertMessage.ALERT_ADMIN_ANSWERED)).filteredOn(m -> a.getPublicId().equals(m.escalatedAlertId())).hasSize(1);
        assertThat(h.escalationRows).singleElement().satisfies(e -> {
            assertThat(e.getStatus()).isEqualTo(EscalationStatus.RESOLVED);
            assertThat(e.getResolutionNote()).isEqualTo("An administrator is phoning the ward");
        });
        h.acknowledge(a, admin); // again: nothing new
        assertThat(h.published(AlertMessage.ALERT_ADMIN_ANSWERED)).hasSize(2); // the ward's and the charge nurse's, once each

        h.acknowledge(a, h.nurse);
        assertThat(a.getAcknowledgedBy()).isEqualTo(h.nurse);
        assertThat(h.copyOf(a).getAcknowledgedBy()).isEqualTo(h.nurse);
        assertThat(h.published(AlertMessage.ALERT_ACKNOWLEDGED)).filteredOn(m -> a.getPublicId().equals(m.escalatedAlertId())).hasSize(1);
    }

    @Test
    void anEarlyAnswerOfAnAdminStopsTheClimbToo() {
        Alert a = h.wardAlert();
        h.acknowledge(a, admin);
        h.tick(90);
        h.tick(90);
        assertThat(a.levelOrZero()).isZero();
        assertThat(h.escalationRows).isEmpty();
        assertThat(a.getAcknowledgedAt()).isNull();
    }

    @Test
    void anEmergencyWithoutAWardIsClosedByTheAdminBecauseNoWardSeesIt() {
        Alert a = h.raise("emergency-declared-2", null, true, null);
        h.acknowledge(a, admin);
        assertThat(a.getAcknowledgedBy()).isEqualTo(admin.userId());
    }

    @Test
    void unansweredAlertsFollowCharge() {
        Alert late = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        Alert doctors = h.raise("medication-overdue-1:doctor", h.doctor, true, h.ward);
        Alert emergency = h.wardAlert();
        h.tick(90);
        Alert copy = h.copyOf(emergency);
        Alert answered = h.raise("medication-overdue-2:charge", h.chargeNurse, true, h.ward);
        h.acknowledge(answered, h.chargeNurse);

        h.handover.followCharge(); // nothing changed
        assertThat(h.published(AlertMessage.ALERT_REASSIGNED)).isEmpty();
        when(h.charge.activeChargeNurse(h.ward)).thenReturn(Optional.empty()); // nobody, or no answer
        h.handover.followCharge();
        assertThat(late.getTargetUserId()).isEqualTo(h.chargeNurse);

        UUID next = UUID.randomUUID();
        when(h.charge.activeChargeNurse(h.ward)).thenReturn(Optional.of(next));
        h.handover.followCharge();
        h.handover.followCharge();
        assertThat(late.getTargetUserId()).isEqualTo(next);
        assertThat(copy.getTargetUserId()).isEqualTo(next);
        assertThat(doctors.getTargetUserId()).isEqualTo(h.doctor);
        assertThat(answered.getTargetUserId()).isEqualTo(h.chargeNurse);
        assertThat(h.published(AlertMessage.ALERT_REASSIGNED)).hasSize(2).allMatch(m -> h.chargeNurse.equals(m.targetUserId()));
        h.acknowledge(copy, next);
        assertThat(emergency.getAcknowledgedBy()).isEqualTo(next);
        assertThatThrownBy(() -> h.acknowledge(late, h.chargeNurse)).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void whoDeclaredAnEmergencyReadsWhetherItArrivedWhateverTheirWard() {
        UUID episode = UUID.randomUUID();
        var covering = new CareRoundPrincipal(h.doctor, "DOCTOR", null, UUID.randomUUID());
        assertThat(h.query.getEmergencyAlert(episode, covering).raised()).isFalse();
        Alert a = h.raise("emergency-declared-" + episode, null, true, h.ward);
        a.setRaisedBy(h.doctor);
        assertThat(h.query.getEmergencyAlert(episode, covering).raised()).isTrue();
        assertThat(h.query.getEmergencyAlert(episode, covering).chargeNurseAlertedAt()).isNull();
        h.tick(90);
        assertThat(h.query.getEmergencyAlert(episode, covering).chargeNurseAlertedAt()).isNotNull();
        h.acknowledge(a, h.nurse);
        assertThat(h.query.getEmergencyAlert(episode, covering).acknowledgedBy()).isEqualTo(h.nurse);
        assertThat(h.query.getEmergencyAlert(episode, new CareRoundPrincipal(h.nurse, "NURSE", null, h.ward)).raised()).isTrue();
        // Another doctor covering the ward, whose tap found the emergency active already.
        assertThat(h.query.getEmergencyAlert(episode, new CareRoundPrincipal(UUID.randomUUID(), "DOCTOR", null, UUID.randomUUID())).raised()).isTrue();
    }

    @Test
    void anAdministratorsAnswerNeverLooksLikeTheWards() {
        UUID episode = UUID.randomUUID();
        Alert a = h.raise("emergency-declared-" + episode, null, true, null);
        h.acknowledge(a, admin);
        var seen = h.query.getEmergencyAlert(episode, new CareRoundPrincipal(h.doctor, "DOCTOR", null, h.ward));
        assertThat(seen.wardKnown()).isFalse();
        assertThat(seen.acknowledgedBy()).isNull();
        assertThat(seen.acknowledgedAt()).isNull();
        assertThat(seen.adminAnsweredBy()).isEqualTo(admin.userId());
    }

    @Test
    void anAlertLeavesTheOldChargeNurseEvenIfTheNewOneHasACopyAlready() {
        Alert late = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        UUID next = UUID.randomUUID();
        Alert has = h.raise("medication-overdue-1:charge", next, true, h.ward); // the ladder ran before the change was seen
        when(h.charge.activeChargeNurse(h.ward)).thenReturn(Optional.of(next));
        h.handover.followCharge();
        h.handover.followCharge();
        assertThat(late.getResolvedAt()).isNotNull();
        assertThat(late.getTargetUserId()).isEqualTo(h.chargeNurse);
        assertThat(has.getResolvedAt()).isNull();
        assertThat(h.published(AlertMessage.ALERT_REASSIGNED)).singleElement().satisfies(m -> assertThat(m.targetUserId()).isEqualTo(h.chargeNurse));
        assertThat(h.published(AlertMessage.ALERT_RAISED)).noneMatch(m -> late.getPublicId().equals(m.alertId()) && next.equals(m.targetUserId()));
    }

    @Test
    void chargeThatComesBackBringsTheAlertBack() {
        Alert first = h.raise("medication-overdue-1:charge", h.chargeNurse, true, h.ward);
        UUID other = UUID.randomUUID();
        Alert copy = h.raise("medication-overdue-1:charge", other, true, h.ward);
        when(h.charge.activeChargeNurse(h.ward)).thenReturn(Optional.of(other));
        h.handover.followCharge();
        assertThat(first.getResolvedAt()).isNotNull();
        when(h.charge.activeChargeNurse(h.ward)).thenReturn(Optional.of(h.chargeNurse));
        h.handover.followCharge();
        assertThat(copy.getResolvedAt()).isNull();
        assertThat(copy.getTargetUserId()).isEqualTo(h.chargeNurse);
    }
}
