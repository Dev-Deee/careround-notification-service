package com.dayo.careround.notificationservice.services;

import com.fasterxml.jackson.core.JsonProcessingException;

/**
 * An Error (stack overflow, missing class, out of memory) stops a Kafka listener until the service is restarted: no ward would
 * get another alert. As an exception it is retried, recorded and dead-lettered like any other failure of that one event.
 */
final class ListenerErrors {

    private ListenerErrors() {}

    interface Handling {
        void run() throws JsonProcessingException;
    }

    static void asExceptions(Handling handling) throws JsonProcessingException {
        try {
            handling.run();
        } catch (Error e) {
            throw new IllegalStateException("Error while handling an event", e);
        }
    }
}
