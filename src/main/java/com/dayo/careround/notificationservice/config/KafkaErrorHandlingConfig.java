package com.dayo.careround.notificationservice.config;

import org.springframework.kafka.listener.BackOffHandler;
import org.springframework.kafka.listener.DefaultBackOffHandler;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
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

    // Transient failures (gRPC UNAVAILABLE/DEADLINE_EXCEEDED, DB hiccups) are retried 1s, 2s, 4s, 8s,
    // then the record is published to "<topic>-dlt" and the offset moves on. Poison messages
    // (unparseable JSON, missing ids) skip the retries and go straight to the dead-letter topic.
    // Total time per record stays well under max.poll.interval.ms even with gRPC deadlines.
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<Object, Object> kafkaTemplate) {
        return handler(kafkaTemplate, new DefaultBackOffHandler());
    }

    static DefaultErrorHandler handler(KafkaTemplate<Object, Object> kafkaTemplate, BackOffHandler waiting) {
        ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
        backOff.setMaxAttempts(4);

        DefaultErrorHandler handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafkaTemplate), backOff, waiting);
        handler.addNotRetryableExceptions(JsonProcessingException.class, IllegalArgumentException.class);
        // A declared emergency waits for the database however long that takes: in the dead-letter topic nobody would see it.
        handler.setBackOffFunction((record, e) -> "PATIENT_EMERGENCY_DECLARED".equals(record.topic()) && databaseAway(e)
                ? new FixedBackOff(2000L, FixedBackOff.UNLIMITED_ATTEMPTS) : null); // null: the back-off above
        return handler;
    }

    // The database cannot be reached. An error about the record itself is not included: it would block the emergencies behind it.
    static boolean databaseAway(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof CannotCreateTransactionException || t instanceof DataAccessResourceFailureException
                    || t instanceof TransientDataAccessException || t instanceof RecoverableDataAccessException) return true;
        }
        return false;
    }
}
