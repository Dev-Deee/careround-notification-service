package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.controllers.EscalationController;
import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.data.models.enums.EscalationTargetType;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.dto.request.CreateEscalationRequest;
import com.dayo.careround.notificationservice.dto.response.EscalationResponse;
import com.dayo.careround.notificationservice.exception.AlertNotFoundException;
import com.dayo.careround.notificationservice.exception.DownstreamServiceUnavailableException;
import com.dayo.careround.notificationservice.exception.EscalationNotFoundException;
import com.dayo.careround.notificationservice.grpc.EscalationTargetClient;
import com.dayo.careround.notificationservice.security.CareRoundPrincipal;
import jakarta.validation.Validation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.access.prepost.PreAuthorize;

import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class EscalationServiceTest {

    private final LadderHarness h = new LadderHarness();
    private final EscalationTargetClient targets = mock(EscalationTargetClient.class);
    private final EscalationService service =
            new EscalationService(h.escalations, h.alerts, h.charge, targets, h.publisher, h.tx, h.clock);
    private final UUID adminId = UUID.randomUUID();
    private final CareRoundPrincipal admin = new CareRoundPrincipal(adminId, "ADMIN", null, null);
    private final CareRoundPrincipal charge = new CareRoundPrincipal(h.chargeNurse, "NURSE", "STAFF_NURSE", h.ward);
    private final CareRoundPrincipal nurse = new CareRoundPrincipal(h.nurse, "NURSE", "STAFF_NURSE", h.ward);

    @BeforeEach
    void setUp() {
        when(h.charge.requireActiveChargeNurse(h.ward)).thenReturn(Optional.of(h.chargeNurse));
        when(h.escalations.findByPublicIdForUpdate(any())).thenAnswer(i -> h.escalationRows.stream()
                .filter(e -> e.getPublicId().equals(i.getArgument(0))).findFirst());
        when(h.escalations.findAll(any(Specification.class), any(Pageable.class))).thenReturn(Page.empty());
    }

    private EscalationResponse escalate(EscalationTargetType type, UUID id, CareRoundPrincipal who) {
        return service.create(new CreateEscalationRequest(type, id, "needs an admin"), who);
    }

    @Test
    void chargeNurseEscalatesAWardAlertToTheAdminFeed() {
        Alert a = h.wardAlert();
        EscalationResponse r = escalate(EscalationTargetType.ALERT, a.getPublicId(), charge);
        assertThat(r.raisedBy()).isEqualTo(h.chargeNurse);
        assertThat(r.automatic()).isFalse();
        assertThat(r.status()).isEqualTo(EscalationStatus.OPEN);
        assertThat(r.wardId()).isEqualTo(h.ward);
        AlertMessage m = h.published(AlertMessage.ALERT_ESCALATED).get(0);
        assertThat(m.alertId()).isEqualTo(a.getPublicId());
        assertThat(m.targetUserId()).isNull();
        assertThat(m.eventId()).isEqualTo("escalation-" + r.publicId());
        assertThat(m.toString()).doesNotContain("needs an admin");
    }

    // Admin screens ring for an emergency only, and must not have to read that out of the reason.
    @Test
    void theListSaysWhatEachAlertIsAbout() {
        Alert a = h.wardAlert();
        assertThat(escalate(EscalationTargetType.ALERT, a.getPublicId(), charge).alertType()).isEqualTo(a.getType());
        assertThat(escalate(EscalationTargetType.TASK, UUID.randomUUID(), charge).alertType()).isNull();
        when(h.escalations.findAll(any(Specification.class), any(Pageable.class))).thenReturn(new org.springframework.data.domain.PageImpl<>(h.escalationRows));
        when(h.alerts.findByPublicIdIn(java.util.List.of(a.getPublicId()))).thenReturn(java.util.List.of(a));
        assertThat(service.list(null, null, null, null, admin).items()).extracting(EscalationResponse::alertType).containsExactly(a.getType(), null);
    }

    @Test
    void aNursesTaskAndRoundAreStoredWithoutALookup() {
        UUID task = UUID.randomUUID(), round = UUID.randomUUID();
        escalate(EscalationTargetType.TASK, task, charge);
        escalate(EscalationTargetType.ROUND, round, charge);
        assertThat(h.published).extracting(AlertMessage::type).containsExactly("TASK", "ROUND");
        assertThat(h.published).extracting(AlertMessage::taskPublicId).containsExactly(task, null);
        assertThat(h.escalationRows).extracting(Escalation::getTargetId).containsExactly(task, round);
        assertThat(h.escalationRows).extracting(Escalation::getWardId).containsOnly(h.ward);
        verifyNoInteractions(targets);
    }

    @Test
    void anAdminsTaskAndRoundTakeTheWardOfTheirTarget() {
        UUID task = UUID.randomUUID(), round = UUID.randomUUID(), roundWard = UUID.randomUUID(), unknown = UUID.randomUUID();
        when(targets.findWardId(EscalationTargetType.TASK, task)).thenReturn(Optional.of(h.ward));
        when(targets.findWardId(EscalationTargetType.ROUND, round)).thenReturn(Optional.of(roundWard));
        when(targets.findWardId(EscalationTargetType.TASK, unknown)).thenReturn(Optional.empty());
        assertThat(escalate(EscalationTargetType.TASK, task, admin).wardId()).isEqualTo(h.ward);
        assertThat(escalate(EscalationTargetType.ROUND, round, admin).wardId()).isEqualTo(roundWard);
        assertThat(escalate(EscalationTargetType.TASK, unknown, admin).wardId()).isNull(); // still escalated
        assertThat(h.published).extracting(AlertMessage::wardId).containsExactly(h.ward, roundWard, null);
    }

    @Test
    void aNurseWithoutChargeADoctorAndAnotherWardsChargeAreDenied() {
        Alert mine = h.wardAlert();
        assertThatThrownBy(() -> escalate(EscalationTargetType.ALERT, mine.getPublicId(), nurse)).isInstanceOf(AccessDeniedException.class);
        CareRoundPrincipal doctor = new CareRoundPrincipal(h.chargeNurse, "DOCTOR", null, h.ward);
        assertThatThrownBy(() -> escalate(EscalationTargetType.TASK, UUID.randomUUID(), doctor)).isInstanceOf(AccessDeniedException.class);
        Alert other = h.raise("emergency-declared-9", null, true, UUID.randomUUID());
        assertThatThrownBy(() -> escalate(EscalationTargetType.ALERT, other.getPublicId(), charge)).isInstanceOf(AccessDeniedException.class);
        assertThat(h.escalationRows).isEmpty();
        assertThat(h.published).isEmpty();
    }

    @Test
    void wardServiceDownIs503ForNursesAndIrrelevantForAdmins() {
        when(h.charge.requireActiveChargeNurse(h.ward)).thenThrow(new DownstreamServiceUnavailableException("down"));
        Alert a = h.wardAlert();
        assertThatThrownBy(() -> escalate(EscalationTargetType.ALERT, a.getPublicId(), charge))
                .isInstanceOf(DownstreamServiceUnavailableException.class);
        assertThat(escalate(EscalationTargetType.ALERT, a.getPublicId(), admin).raisedBy()).isEqualTo(adminId);
    }

    @Test
    void unknownAlertIs404() {
        assertThatThrownBy(() -> escalate(EscalationTargetType.ALERT, UUID.randomUUID(), admin)).isInstanceOf(AlertNotFoundException.class);
    }

    @Test
    void aBlankReasonIsInvalid() {
        try (var factory = Validation.buildDefaultValidatorFactory()) {
            assertThat(factory.getValidator().validate(new CreateEscalationRequest(EscalationTargetType.TASK, UUID.randomUUID(), "  "))).hasSize(1);
            assertThat(factory.getValidator().validate(new CreateEscalationRequest(null, null, "x"))).hasSize(2);
        }
    }

    @Test
    void resolveIsIdempotentAndPublishesNothing() {
        EscalationResponse created = escalate(EscalationTargetType.TASK, UUID.randomUUID(), charge);
        int messages = h.published.size();
        EscalationResponse first = service.resolve(created.publicId(), "handled", admin);
        h.clock.plusSeconds(60);
        EscalationResponse again = service.resolve(created.publicId(), "other", new CareRoundPrincipal(UUID.randomUUID(), "ADMIN", null, null));
        assertThat(first.status()).isEqualTo(EscalationStatus.RESOLVED);
        assertThat(first.resolvedBy()).isEqualTo(adminId);
        assertThat(again).isEqualTo(first);
        assertThat(h.published).hasSize(messages);
    }

    @Test
    void resolvingAnUnknownEscalationIs404() {
        assertThatThrownBy(() -> service.resolve(UUID.randomUUID(), null, admin)).isInstanceOf(EscalationNotFoundException.class);
    }

    @Test
    void systemEscalationsShowNoRaiserAndAnAckedOneStaysAsResolved() {
        Alert a = h.wardAlert();
        h.tick(90);
        h.tick(90);
        h.acknowledge(a, h.nurse);
        EscalationResponse r = service.resolve(h.escalationRows.get(0).getPublicId(), "late", admin);
        assertThat(r.raisedBy()).isNull();
        assertThat(r.automatic()).isTrue();
        assertThat(r.resolvedBy()).isEqualTo(h.nurse);
        assertThat(r.resolvedAutomatically()).isTrue();
    }

    @Test
    void listIsForAdminsAndTheCurrentChargeNurse() {
        service.list(null, null, -1, 5000, admin);
        service.list(EscalationStatus.OPEN, h.ward, 0, 10, charge);
        assertThatThrownBy(() -> service.list(null, null, null, null, nurse)).isInstanceOf(AccessDeniedException.class);
        assertThatThrownBy(() -> service.list(null, UUID.randomUUID(), null, null, charge)).isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void controllerRolesAreDeclared() {
        var roles = Arrays.stream(EscalationController.class.getDeclaredMethods())
                .filter(m -> m.isAnnotationPresent(PreAuthorize.class))
                .collect(java.util.stream.Collectors.toMap(java.lang.reflect.Method::getName, m -> m.getAnnotation(PreAuthorize.class).value()));
        assertThat(roles).containsEntry("resolve", "hasRole('ADMIN')").containsOnlyKeys("create", "list", "resolve");
        assertThat(roles.get("create")).doesNotContain("DOCTOR");
    }
}
