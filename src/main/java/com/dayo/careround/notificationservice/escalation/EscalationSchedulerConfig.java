package com.dayo.careround.notificationservice.escalation;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

// The ladder's own threads: one each for polling, reconciliation, following charge and the handled-events purge, so none delays another or any other job.
@Configuration
public class EscalationSchedulerConfig {

    public static final String SCHEDULER = "escalationTaskScheduler";

    @Bean(name = SCHEDULER)
    public ThreadPoolTaskScheduler escalationTaskScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(4);
        scheduler.setThreadNamePrefix("escalation-");
        return scheduler;
    }
}
