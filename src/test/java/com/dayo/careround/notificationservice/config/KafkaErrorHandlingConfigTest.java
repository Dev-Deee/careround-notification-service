package com.dayo.careround.notificationservice.config;

import com.dayo.careround.notificationservice.services.FamilyMessageException;
import com.dayo.careround.notificationservice.services.GivenUpEvents;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.BackOffHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.CannotCreateTransactionException;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** A declared emergency is not dead-lettered while the database is away; every other failure is, after four retries. */
class KafkaErrorHandlingConfigTest {

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<Object, Object> kafka = mock(KafkaTemplate.class);

    // Attempts until the record is given up on, or 50.
    private final GivenUpEvents givenUp = mock(GivenUpEvents.class);

    private int attempts(String topic, RuntimeException cause) {
        when(kafka.send(any(org.apache.kafka.clients.producer.ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        DefaultErrorHandler handler = KafkaErrorHandlingConfig.handler(kafka, new BackOffHandler() {
            @Override
            public void onNextBackOff(MessageListenerContainer c, Exception e, long wait) {
                // no waiting in a test
            }
        }, givenUp);
        ConsumerRecord<String, String> record = new ConsumerRecord<>(topic, 0, 0L, "k", "{}");
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        when(container.isRunning()).thenReturn(true);
        for (int i = 1; i <= 50; i++) {
            try {
                handler.handleRemaining(new ListenerExecutionFailedException("failed", cause), List.of(record), mock(Consumer.class), container);
                return i;
            } catch (RuntimeException retry) {
                // sought back: the record is delivered again
            }
        }
        return 50;
    }

    @Test
    void onlyAnEmergencyWaitsForTheDatabase() {
        RuntimeException away = new CannotCreateTransactionException("no connection");
        RuntimeException readOnly = new org.springframework.jdbc.UncategorizedSQLException("insert", null, new java.sql.SQLException("read-only transaction"));
        for (String topic : List.of("PATIENT_EMERGENCY_DECLARED", "PATIENT_EMERGENCY_RESOLVED")) {
            assertThat(attempts(topic, away)).isEqualTo(50);
            assertThat(attempts(topic, new RuntimeException(readOnly))).isEqualTo(50);
        }
        verify(kafka, never()).send(any(org.apache.kafka.clients.producer.ProducerRecord.class));
        assertThat(attempts("TASK_OVERDUE", away)).isEqualTo(5);
        // must not block the emergencies behind it
        assertThat(attempts("PATIENT_EMERGENCY_DECLARED", new DataIntegrityViolationException("this record"))).isEqualTo(5);
        assertThat(attempts("PATIENT_EMERGENCY_DECLARED", new FamilyMessageException(away))).isEqualTo(5);
    }

    @Test
    void anEventIsRecordedBeforeItGoesToTheDeadLettersAndNeverLeavesUnrecordedWhileTheDatabaseIsAway() {
        RuntimeException away = new CannotCreateTransactionException("no connection");
        doThrow(away).when(givenUp).record(any(), any());
        assertThat(attempts("PATIENT_EMERGENCY_DECLARED", new FamilyMessageException(away))).isEqualTo(50);
        assertThat(attempts("PATIENT_REVIEW_COMPLETED", away)).isEqualTo(50);
        verify(kafka, never()).send(any(org.apache.kafka.clients.producer.ProducerRecord.class));

        doNothing().when(givenUp).record(any(), any());
        assertThat(attempts("PATIENT_EMERGENCY_DECLARED", new FamilyMessageException(away))).isEqualTo(5);
        var order = inOrder(givenUp, kafka);
        order.verify(givenUp, atLeastOnce()).record(any(), any());
        order.verify(kafka).send(any(org.apache.kafka.clients.producer.ProducerRecord.class));
    }
}
