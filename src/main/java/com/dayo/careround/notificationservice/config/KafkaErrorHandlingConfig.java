package com.dayo.careround.notificationservice.config;

import com.dayo.careround.notificationservice.services.FamilyMessageException;
import com.dayo.careround.notificationservice.services.GivenUpEvents;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.TransactionException;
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
            givenUp.record(record, e);
            deadLetters.accept(record, e);
        };
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff, waiting);
        handler.addNotRetryableExceptions(JsonProcessingException.class, IllegalArgumentException.class);
        // An emergency waits for the database however long that takes: in the dead-letter topic nobody would see it. Its end
        // waits too, or the alert would be raised for an emergency that is already over.
        handler.setBackOffFunction((record, e) -> EMERGENCY_TOPICS.contains(record.topic()) && databaseFails(e)
                ? new FixedBackOff(2000L, FixedBackOff.UNLIMITED_ATTEMPTS) : null); // null: the back-off above
        return handler;
    }

    // Away, full, read-only... Not included: data this record cannot have (it would block the emergencies behind it), and the
    // family's message.
    static boolean databaseFails(Throwable e) {
        boolean database = false;
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof DataIntegrityViolationException || t instanceof FamilyMessageException) return false;
            database |= t instanceof DataAccessException || t instanceof TransactionException;
        }
        return database;
    }
}
