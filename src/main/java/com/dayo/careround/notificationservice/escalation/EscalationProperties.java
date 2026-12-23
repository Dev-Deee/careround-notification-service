package com.dayo.careround.notificationservice.escalation;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Getter
@Setter
@Component
@ConfigurationProperties(prefix = "app.escalation")
public class EscalationProperties {

    private long level1Seconds = 90;
    private long level2Seconds = 90;
    private long backfillMaxAgeMinutes = 60;
    private long retryBackoffMs = 30000;
    private long fallbackPollMs = 10000;
    private int batchSize = 100;
    private int enqueueBacklog = 1000;
    private String queueKey = "careround:alert-escalations";

    public Duration level1Window() {
        return Duration.ofSeconds(level1Seconds);
    }

    public Duration level2Window() {
        return Duration.ofSeconds(level2Seconds);
    }

    public Duration backfillMaxAge() {
        return Duration.ofMinutes(backfillMaxAgeMinutes);
    }
}
