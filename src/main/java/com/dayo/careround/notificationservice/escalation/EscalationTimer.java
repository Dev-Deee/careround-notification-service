package com.dayo.careround.notificationservice.escalation;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

// Queue updates from the write paths: after commit, off the caller's thread (raising or acknowledging an alert never
// waits on Redis), one thread so updates keep their order, fail open (WARN; the worker repairs the queue at its next poll).
@Slf4j
@Component
public class EscalationTimer {

    private final EscalationQueue queue;
    private final Executor executor;
    private final AtomicBoolean missedUpdate = new AtomicBoolean();

    // The executor is deliberately not a bean: an Executor bean would make Spring Boot's own auto-configuration back off.
    @Autowired
    public EscalationTimer(EscalationQueue queue, EscalationProperties properties) {
        this(queue, new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(properties.getEnqueueBacklog()), r -> {
            Thread t = new Thread(r, "escalation-enqueue");
            t.setDaemon(true);
            return t;
        }));
    }

    EscalationTimer(EscalationQueue queue, Executor executor) {
        this.queue = queue;
        this.executor = executor;
    }

    public void scheduleAfterCommit(UUID alertPublicId, Instant at) {
        afterCommit(() -> queue.schedule(alertPublicId, at), "queue", alertPublicId);
    }

    public void removeAfterCommit(UUID alertPublicId) {
        afterCommit(() -> queue.remove(alertPublicId), "dequeue", alertPublicId);
    }

    // Whether an update has failed since the last call: the queue may then lack an alert, although Redis answers again.
    boolean takeMissedUpdate() {
        return missedUpdate.getAndSet(false);
    }

    @PreDestroy
    void shutdown() {
        if (executor instanceof ExecutorService service) service.shutdownNow(); // rebuilt at startup
    }

    private void afterCommit(Runnable action, String what, UUID id) {
        Runnable safe = () -> {
            try {
                action.run();
            } catch (RuntimeException e) {
                warn(what, id, e);
            }
        };
        Runnable submit = () -> {
            try {
                executor.execute(safe);
            } catch (RuntimeException e) { // backlog full, or shutting down
                warn(what, id, e);
            }
        };
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    submit.run();
                }
            });
        } else {
            submit.run();
        }
    }

    private void warn(String what, UUID id, RuntimeException e) {
        missedUpdate.set(true);
        log.warn("Could not {} alert {} on the escalation queue (reconciliation will fix it): {}", what, id, e.getMessage());
    }
}
