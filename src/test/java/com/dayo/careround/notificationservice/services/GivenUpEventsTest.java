package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.config.JacksonConfig;
import com.dayo.careround.notificationservice.data.models.FailedAlert;
import com.dayo.careround.notificationservice.data.repositories.FailedAlertRepository;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.fasterxml.jackson.core.JsonParseException;
import io.grpc.Status;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/** Nothing that concerns a family message or an emergency alert is given up on silently. */
@ExtendWith(OutputCaptureExtension.class)
class GivenUpEventsTest {

    private final NotificationService notifications = mock(NotificationService.class);
    private final FailedAlertRepository failed = mock(FailedAlertRepository.class);
    private final AlertPublisher publisher = mock(AlertPublisher.class);
    private final GivenUpEvents events = new GivenUpEvents(notifications, failed, publisher, new JacksonConfig().objectMapper());
    private final UUID patient = UUID.randomUUID(), ward = UUID.randomUUID();

    private void giveUp(String topic, String group, String value, Exception cause) {
        events.record(new ConsumerRecord<>(topic, 0, 7L, "k", value), new ListenerExecutionFailedException("failed", group, cause));
    }

    private String event() {
        return "{\"patientId\":\"" + patient + "\",\"wardId\":\"" + ward + "\"}";
    }

    @Test
    void aFamilyMessageIsSavedAsFailedWithItsCauseAndPatient() {
        giveUp("PATIENT_EMERGENCY_DECLARED", GivenUpEvents.FAMILY_GROUP, event(), new FamilyMessageException(Status.UNAVAILABLE.asRuntimeException()));
        verify(notifications).recordFailure(eq("k"), any(), eq(""), eq("PATIENT_EMERGENCY_DECLARED"), contains("UNAVAILABLE"), eq(patient), any());
        giveUp("PATIENT_REVIEW_COMPLETED", "notification-service-group", event(), new NullPointerException("secret"));
        verify(notifications).recordFailure(eq("k"), any(), eq(""), eq("PATIENT_REVIEW_COMPLETED"), eq("a programming error (NullPointerException)"), eq(patient), any());
        giveUp("PATIENT_REVIEW_COMPLETED", "notification-service-group", "{broken", new JsonParseException(null, "quotes the event"));
        verify(notifications).recordFailure(eq("k"), any(), eq(""), eq("PATIENT_REVIEW_COMPLETED"), eq("the event is unusable (JsonParseException)"), isNull(), isNull());
        verifyNoInteractions(failed, publisher);
    }

    @Test
    void aLostEmergencyAlertIsAnErrorInTheLogARecordAndOnTheAdminsScreens(CapturedOutput output) {
        giveUp("PATIENT_EMERGENCY_DECLARED", "notification-service-group", event(), new IllegalStateException("x"));
        ArgumentCaptor<FailedAlert> saved = ArgumentCaptor.forClass(FailedAlert.class);
        verify(failed).saveAndFlush(saved.capture());
        assertThat(saved.getValue()).returns("k", FailedAlert::getSourceEventId).returns(patient, FailedAlert::getPatientId)
                .returns(ward, FailedAlert::getWardId).returns("a programming error (IllegalStateException)", FailedAlert::getCause);
        ArgumentCaptor<AlertMessage> pushed = ArgumentCaptor.forClass(AlertMessage.class);
        verify(publisher).publish(pushed.capture());
        assertThat(pushed.getValue()).returns(AlertMessage.ALERT_ESCALATED, AlertMessage::kind).returns("CRITICAL", AlertMessage::severity).returns(patient, AlertMessage::patientId);
        assertThat(output).contains("ERROR").contains("may NOT have been alerted");
        verifyNoInteractions(notifications);
    }

    @Test
    void anUnknownGroupCountsAsTheWardsAlertAndASecondAttemptDoesNotRecordItTwice() {
        when(failed.existsBySourceEventId("k")).thenReturn(true);
        giveUp("PATIENT_EMERGENCY_DECLARED", null, event(), new IllegalStateException());
        verify(failed, never()).saveAndFlush(any());
        verify(publisher).publish(any()); // the first attempt may have stopped before this
    }

    @Test
    void whileTheDatabaseIsAwayItIsNotGivenUpOnButARowItRefusesDoesNotBlock(CapturedOutput output) {
        doThrow(new DataAccessResourceFailureException("away")).when(notifications).recordFailure(any(), any(), any(), any(), any(), any(), any());
        assertThatThrownBy(() -> giveUp("PATIENT_REVIEW_COMPLETED", null, event(), new IllegalStateException())).isInstanceOf(DataAccessResourceFailureException.class);
        when(failed.existsBySourceEventId(any())).thenThrow(new DataAccessResourceFailureException("away"));
        assertThatThrownBy(() -> giveUp("PATIENT_EMERGENCY_DECLARED", null, event(), new IllegalStateException())).isInstanceOf(DataAccessResourceFailureException.class);
        doThrow(new DataIntegrityViolationException("row")).when(notifications).recordFailure(any(), any(), any(), any(), any(), any(), any());
        giveUp("PATIENT_REVIEW_COMPLETED", null, event(), new IllegalStateException());
        assertThat(output).contains("could NOT be saved");
    }

    @Test
    void anOverdueAlertThatIsGivenUpOnIsSavedAndShownToo(CapturedOutput output) {
        UUID task = UUID.randomUUID();
        for (String topic : new String[]{"MEDICATION_OVERDUE", "TASK_OVERDUE"}) {
            clearInvocations(failed, publisher);
            giveUp(topic, "notification-service-group", "{\"patientId\":\"" + patient + "\",\"taskPublicId\":\"" + task + "\"}", new IllegalStateException());
            ArgumentCaptor<FailedAlert> saved = ArgumentCaptor.forClass(FailedAlert.class);
            verify(failed).saveAndFlush(saved.capture());
            assertThat(saved.getValue()).returns(topic, FailedAlert::getEventType).returns(patient, FailedAlert::getPatientId);
            ArgumentCaptor<AlertMessage> pushed = ArgumentCaptor.forClass(AlertMessage.class);
            verify(publisher).publish(pushed.capture());
            assertThat(pushed.getValue()).returns(topic, AlertMessage::type).returns(task, AlertMessage::taskPublicId)
                    .returns(topic.startsWith("MED") ? "CRITICAL" : "HIGH", AlertMessage::severity);
        }
        assertThat(output).contains("ERROR").contains("may NOT have been alerted").doesNotContain("EMERGENCY");
        verifyNoInteractions(notifications);
    }

    @Test
    void otherEventsAreOnlyDeadLettered() {
        giveUp("TASK_COMPLETED", "notification-service-group", event(), new IllegalStateException());
        verifyNoInteractions(notifications, failed, publisher);
    }

    @Test
    void aRowTheDatabaseRefusesIsStillShownOnTheAdminsScreensAndAnErrorDoesNotEscape(CapturedOutput output) {
        when(failed.saveAndFlush(any())).thenThrow(new DataIntegrityViolationException("row"));
        giveUp("PATIENT_EMERGENCY_DECLARED", null, event(), new IllegalStateException());
        verify(publisher).publish(any());
        doThrow(new NoClassDefFoundError()).when(failed).saveAndFlush(any());
        giveUp("PATIENT_EMERGENCY_DECLARED", null, event(), new IllegalStateException());
        verify(publisher, times(2)).publish(any());
        doThrow(new NoClassDefFoundError()).when(notifications).recordFailure(any(), any(), any(), any(), any(), any(), any());
        giveUp("PATIENT_REVIEW_COMPLETED", null, event(), new IllegalStateException());
        assertThat(output).contains("NoClassDefFoundError");
    }
}
