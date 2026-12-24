package com.dayo.careround.notificationservice.config;

import com.dayo.careround.notificationservice.services.FamilyMessageException;
import com.dayo.careround.notificationservice.services.GivenUpEvents;
import com.dayo.careround.notificationservice.services.DatabaseOutage;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.util.Set;
import org.springframework.kafka.listener.BackOffHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultBackOffHandler;
import org.springframework.util.backoff.FixedBackOff;
import com.fasterxml.jackson.core.JsonProcessingException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Slf4j
@Configuration
public class KafkaErrorHandlingConfig {

    private static final Set<String> EMERGENCY_TOPICS = Set.of("PATIENT_EMERGENCY_DECLARED", "PATIENT_EMERGENCY_RESOLVED");

    // Transient failures (gRPC UNAVAILABLE/DEADLINE_EXCEEDED, DB hiccups) are retried 1s, 2s, 4s, 8s,
    // then the record is published to "<topic>-dlt" and the offset moves on. Poison messages
    // (unparseable JSON, missing ids) skip the retries and go straight to the dead-letter topic.
    // Total time per record stays well under max.poll.interval.ms even with gRPC deadlines.
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<Object, Object> kafkaTemplate, GivenUpEvents givenUp) {
        return handler(kafkaTemplate, new DefaultBackOffHandler(), givenUp);
    }

    static DefaultErrorHandler handler(KafkaTemplate<Object, Object> kafkaTemplate, BackOffHandler waiting, GivenUpEvents givenUp) {
        ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
        backOff.setMaxAttempts(4);

        DeadLetterPublishingRecoverer deadLetters = new DeadLetterPublishingRecoverer(kafkaTemplate);
        // Recorded first. If that fails (database away), the error handler delivers the event again from the start, retries included.
        ConsumerRecordRecoverer recoverer = (record, e) -> {
            try {
                boolean saved = givenUp.record(record, e);
                try {
                    deadLetters.accept(record, e);
                } catch (RuntimeException | Error refused) {
                    if (!saved) throw refused;
                    // The admins have it. Starting over would hold up the emergencies behind it.
                    log.error("{} {} is recorded for the admins but could not be written to the dead letters: {}", record.topic(), record.key(), refused.toString());
                }
            } catch (Error error) { // out of here it would stop the listener until the service is restarted
                throw new IllegalStateException("Error while giving up on an event", error);
            }
        };
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff, waiting);
        handler.addNotRetryableExceptions(JsonProcessingException.class, IllegalArgumentException.class);
        // An emergency waits for the database however long that takes: in the dead-letter topic nobody would see it. Its end
        // waits too, or the alert would be raised for an emergency that is already over.
        handler.setBackOffFunction((record, e) -> EMERGENCY_TOPICS.contains(record.topic()) && databaseFails(e)
                ? new FixedBackOff(2000L, FixedBackOff.UNLIMITED_ATTEMPTS) : null); // null: the back-off above
        handler.setRetryListeners((record, e, attempt) -> reportWaitingEmergency(record, e, attempt, givenUp));
        return handler;
    }

    // Not included: the family's message, which is recorded for the admins and must not wait like the ward's alert.
    static boolean databaseFails(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof FamilyMessageException) return false;
        }
        return DatabaseOutage.causes(e);
    }

    // Waiting is right, waiting silently is not: ERROR at the third attempt and every 15th.
    private static void reportWaitingEmergency(ConsumerRecord<?, ?> record, Exception e, int attempt, GivenUpEvents givenUp) {
        if (EMERGENCY_TOPICS.contains(record.topic()) && databaseFails(e) && (attempt == 3 || attempt % 15 == 0)) {
            log.error("{} {} still waits for the database (attempt {}): the ward has NOT been told yet", record.topic(), record.key(), attempt);
            if (attempt == 3) givenUp.waiting(record); // once, on the admins' screens
        }
    }
}
