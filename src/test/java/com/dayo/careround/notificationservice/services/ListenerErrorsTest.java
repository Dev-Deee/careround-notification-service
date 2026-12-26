package com.dayo.careround.notificationservice.services;

import com.dayo.careround.notificationservice.escalation.HandledEventService;
import com.dayo.careround.notificationservice.grpc.ActivationTokenClient;
import com.dayo.careround.notificationservice.grpc.NextOfKinClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.annotation.KafkaListener;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.mock;

/** An Error out of any listener would stop it until a restart. */
class ListenerErrorsTest {

    // Reading the event is the first thing every listener does.
    private final ObjectMapper broken = new ObjectMapper() {
        @Override
        public <T> T readValue(String content, Class<T> type) {
            throw new StackOverflowError();
        }
    };

    @Test
    void noListenerLetsAnErrorOut() throws Exception {
        Object clinical = new ClinicalEventConsumer(mock(NextOfKinClient.class), mock(NotificationService.class), mock(AlertService.class),
                mock(FamilyMessages.class), mock(HandledEventService.class), broken,
                mock(com.dayo.careround.notificationservice.grpc.EmergencyStatusClient.class), mock(com.dayo.careround.notificationservice.grpc.PatientWardClient.class));
        Object users = new UserEventConsumer(mock(ActivationTokenClient.class), mock(NotificationService.class), broken);
        int listeners = 0;
        for (Object consumer : new Object[]{clinical, users}) {
            for (Method m : consumer.getClass().getDeclaredMethods()) {
                if (!m.isAnnotationPresent(KafkaListener.class)) continue;
                listeners++;
                Throwable thrown = catchThrowable(() -> m.invoke(consumer, new ConsumerRecord<>("t", 0, 0L, "k", "{}")));
                assertThat(thrown).isInstanceOf(InvocationTargetException.class);
                assertThat(thrown.getCause()).as(m.getName()).isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(StackOverflowError.class);
            }
        }
        assertThat(listeners).isGreaterThanOrEqualTo(12);
    }
}
