package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.data.models.SentNotification;
import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.models.enums.NotificationStatus;
import com.dayo.careround.notificationservice.data.repositories.SentNotificationRepository;
import com.dayo.careround.notificationservice.exception.DownstreamServiceUnavailableException;
import com.dayo.careround.notificationservice.exception.ResendRefusedException;
import com.dayo.careround.notificationservice.grpc.EmergencyStatusClient;
import com.dayo.careround.notificationservice.grpc.NextOfKinClient;
import com.dayo.careround.patientservice.grpc.NextOfKinResponse;
import com.dayo.careround.roundservice.grpc.EmergencyStatusResponse;
import io.grpc.Status;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class FamilyMessageResendServiceTest {

    private final SentNotificationRepository rows = mock(SentNotificationRepository.class);
    private final TransactionTemplate tx = mock(TransactionTemplate.class);
    private final NextOfKinClient kin = mock(NextOfKinClient.class);
    private final EmergencyStatusClient emergencies = mock(EmergencyStatusClient.class);
    private final FamilyMessages texts = mock(FamilyMessages.class);
    private final FamilyMessageResendService service = new FamilyMessageResendService(rows, new NotificationService(rows, tx), kin, emergencies, texts);
    private final UUID id = UUID.randomUUID(), patient = UUID.randomUUID(), episode = UUID.randomUUID(), admin = UUID.randomUUID();
    private final SentNotification row = new SentNotification();

    @BeforeEach
    void aFailedEmergencyMessageWithAVerifiedContact() {
        row.setStatus(NotificationStatus.FAILED);
        row.setEventType("PATIENT_EMERGENCY_DECLARED");
        row.setIdempotencyKey("emergency-declared-" + episode);
        row.setPatientId(patient);
        row.setFailureReason("the database failed");
        when(rows.findById(id)).thenReturn(Optional.of(row));
        when(rows.findForResend(id)).thenReturn(Optional.of(row));
        when(tx.execute(any())).thenAnswer(i -> ((org.springframework.transaction.support.TransactionCallback<?>) i.getArgument(0)).doInTransaction(null));
        when(kin.getPrimaryNextOfKin(patient)).thenReturn(Optional.of(NextOfKinResponse.newBuilder().setFound(true).setPhone("+2348030000000").build()));
        when(texts.text(any(), any())).thenReturn("text");
        emergency(true, true);
    }

    private void emergency(boolean found, boolean active) {
        when(emergencies.get(episode)).thenReturn(EmergencyStatusResponse.newBuilder().setFound(found).setActive(active).build());
    }

    private void refused(String code) {
        assertThatThrownBy(() -> service.resend(id, admin)).isInstanceOfSatisfying(ResendRefusedException.class, e -> assertThat(e.getCode()).isEqualTo(code));
        assertThat(row.getResentAt()).isNull();
        verify(rows, never()).saveAndFlush(any());
    }

    @Test
    void anActiveEmergencyIsResentOnce() {
        service.resend(id, admin);
        assertThat(row).returns(NotificationStatus.SENT, SentNotification::getStatus).returns(admin, SentNotification::getResentBy)
                .returns("+2348030000000", SentNotification::getRecipient).returns(NotificationChannel.SMS, SentNotification::getChannel)
                .returns("the database failed", SentNotification::getFailureReason);
        assertThatThrownBy(() -> service.resend(id, admin)).hasFieldOrPropertyWithValue("code", "ALREADY_SENT");
        verify(rows, times(1)).saveAndFlush(any());
    }

    @Test
    void anEmergencyThatIsOverIsRefusedAndSaysWhy() {
        emergency(true, false);
        refused("EMERGENCY_OVER");
        assertThatThrownBy(() -> service.resend(id, admin)).hasMessageContaining("emergency is over");
    }

    @Test
    void anEmergencyThatCannotBeShownToBeActiveIsNotResent() {
        emergency(false, false);
        refused("EMERGENCY_UNKNOWN");
        row.setIdempotencyKey("something-else");
        refused("EMERGENCY_UNKNOWN");
        row.setIdempotencyKey("emergency-declared-" + episode);
        when(emergencies.get(episode)).thenThrow(Status.UNAVAILABLE.asRuntimeException());
        assertThatThrownBy(() -> service.resend(id, admin)).isInstanceOf(DownstreamServiceUnavailableException.class);
        verify(rows, never()).saveAndFlush(any());
    }

    @Test
    void aContactWhoIsNotVerifiedNowGetsNothing() {
        when(kin.getPrimaryNextOfKin(patient)).thenReturn(Optional.of(NextOfKinResponse.newBuilder().setReason("NONE_VERIFIED").setPhone("+2348030000000").build()));
        refused("NO_VERIFIED_CONTACT");
    }

    @Test
    void aReviewMessageNeedsNoEmergencyButACodeOrARecordWithoutAPatientIsRefused() {
        row.setPatientId(null);
        refused("NOT_RESENDABLE");
        row.setPatientId(patient);
        row.setEventType("NOK_VERIFICATION_REQUESTED");
        refused("NOT_RESENDABLE");
        row.setEventType("PATIENT_REVIEW_COMPLETED");
        service.resend(id, admin);
        verifyNoInteractions(emergencies);
        assertThat(row.getStatus()).isEqualTo(NotificationStatus.SENT);
    }

    @Test
    void anotherAdminSentItWhileThisOneWasAsking() {
        SentNotification sent = new SentNotification();
        sent.setStatus(NotificationStatus.SENT);
        when(rows.findForResend(id)).thenReturn(Optional.of(sent));
        refused("ALREADY_SENT");
    }
}
