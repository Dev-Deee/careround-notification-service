package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.repositories.HandledEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

// handled_events only bridges an out-of-order arrival (seconds to minutes); after the retention a row can no longer
// matter, because an alert that old is past the backfill guard. PRD 8.6: about 7 days.
@Slf4j
@Component
@RequiredArgsConstructor
public class HandledEventPurge {

    private final HandledEventRepository handledEventRepository;
    private final Clock clock;

    @Value("${app.escalation.handled-events-retention-days:7}")
    private long retentionDays;

    @Scheduled(initialDelayString = "${app.escalation.handled-events-purge-initial-ms:60000}",
            fixedDelayString = "${app.escalation.handled-events-purge-ms:3600000}", scheduler = EscalationSchedulerConfig.SCHEDULER)
    public void purge() {
        try {
            int deleted = purgeOlderThan(Duration.ofDays(retentionDays));
            if (deleted > 0) log.info("Purged {} handled event(s) older than {} days", deleted, retentionDays);
        } catch (RuntimeException e) {
            log.warn("handled_events purge failed, retried next run: {}", e.toString());
        }
    }

    int purgeOlderThan(Duration retention) {
        if (retention.isNegative() || retention.isZero()) throw new IllegalArgumentException("retention must be positive");
        Instant cutoff = clock.instant().minus(retention);
        return handledEventRepository.deleteHandledBefore(cutoff);
    }

    void setRetentionDays(long retentionDays) {
        this.retentionDays = retentionDays;
    }
}
