package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

// Polls the escalation queue and advances due alerts; rebuilds the queue from Postgres at startup and periodically.
@Slf4j
@Component
@RequiredArgsConstructor
public class EscalationWorker {

    private final EscalationQueue queue;
    private final EscalationLadder ladder;
    private final EscalationTimer timer;
    private final EscalationProperties properties;
    private final Clock clock;
    // Only the poll uses these. Both database scans keep their own interval, also when Redis comes and goes.
    private volatile boolean queueLost;
    private volatile Instant lastFallbackAt;
    private volatile Instant lastRequeueAt;

    @Scheduled(fixedDelayString = "${app.escalation.poll-ms:2000}", scheduler = EscalationSchedulerConfig.SCHEDULER)
    public void poll() {
        List<UUID> due;
        try {
            due = queue.due(clock.instant(), properties.getBatchSize());
        } catch (RuntimeException e) {
            log.warn("Escalation queue unavailable, using the database: {}", e.getMessage());
            advanceFromDatabase();
            return;
        }
        if (timer.takeMissedUpdate()) queueLost = true; // Redis was away between two polls
        if (queueLost && isDue(lastRequeueAt)) { // it is back: put every open ladder on it, also those raised meanwhile
            lastRequeueAt = clock.instant();
            queueLost = !reconcile(); // if Postgres or Redis fails here, a later poll tries again
        }
        for (UUID id : due) {
            boolean claimed;
            try {
                claimed = queue.claim(id);
            } catch (RuntimeException e) {
                log.warn("Escalation queue unavailable while claiming {}, using the database: {}", id, e.getMessage());
                advanceFromDatabase();
                return;
            }
            if (claimed) advanceOrRequeue(id);
        }
    }

    // First run right at startup, then every reconcile-ms. Overdue steps run straight from Postgres (works with Redis down).
    @Scheduled(initialDelay = 0, fixedDelayString = "${app.escalation.reconcile-ms:300000}", scheduler = EscalationSchedulerConfig.SCHEDULER)
    public boolean reconcile() { // true when every open ladder was queued or advanced
        Instant now = clock.instant();
        List<Alert> open = ladder.openLadders(now);
        // Counted before the loop: advancing a ladder to level 2 closes it, which would hide alerts the guard left out.
        long total = ladder.countOpenLadders();
        Map<EscalationLadder.Result, Integer> results = new EnumMap<>(EscalationLadder.Result.class);
        int queued = 0;
        boolean queueDown = false, stepFailed = false;
        for (Alert alert : open) {
            UUID id = alert.getPublicId();
            if (!ladder.dueAt(alert).isAfter(now)) {
                try {
                    results.merge(ladder.advance(id), 1, Integer::sum);
                } catch (RuntimeException e) {
                    stepFailed = true;
                    log.warn("Reconciliation could not escalate alert {}: {}", id, e.getMessage());
                }
            } else if (!queueDown) {
                try {
                    queue.schedule(id, ladder.dueAt(alert));
                    queued++;
                } catch (RuntimeException e) {
                    queueDown = true;
                    log.warn("Escalation queue unavailable during reconciliation ({}); open alerts will be queued next run", e.getMessage());
                }
            }
        }
        long old = Math.max(0, total - open.size());
        if (old > 0) {
            log.info("Escalation reconciliation: {} open alert(s) older than {} min not escalated (backfill guard)",
                    old, properties.getBackfillMaxAgeMinutes());
        }
        log.info("Escalation reconciliation: {} open, {} queued, advanced {}", open.size(), queued, results);
        return !queueDown && !stepFailed;
    }

    private boolean isDue(Instant last) {
        return last == null || !clock.instant().isBefore(last.plusMillis(properties.getFallbackPollMs()));
    }

    // Only while Redis is unreachable, and at most every fallback-poll-ms. A step taken here is not repeated when Redis
    // returns: every step re-checks the alert under its row lock.
    private void advanceFromDatabase() {
        queueLost = true;
        if (!isDue(lastFallbackAt)) return;
        Instant now = clock.instant();
        lastFallbackAt = now;
        for (Alert alert : ladder.openLadders(now)) {
            if (ladder.dueAt(alert).isAfter(now)) continue;
            try {
                ladder.advance(alert.getPublicId());
            } catch (RuntimeException e) {
                log.warn("Could not escalate alert {} without the queue, will retry: {}", alert.getPublicId(), e.getMessage());
            }
        }
    }

    private void advanceOrRequeue(UUID id) {
        try {
            ladder.advance(id);
        } catch (RuntimeException e) {
            Instant retryAt = clock.instant().plusMillis(properties.getRetryBackoffMs());
            log.warn("Escalating alert {} failed, retrying at {}: {}", id, retryAt, e.getMessage());
            try {
                queue.schedule(id, retryAt);
            } catch (RuntimeException again) {
                log.warn("Could not re-queue alert {} ({}); the next poll repairs the queue", id, again.getMessage());
                queueLost = true;
            }
        }
    }
}
