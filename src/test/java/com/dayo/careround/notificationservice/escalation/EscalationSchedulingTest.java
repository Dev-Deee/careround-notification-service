package com.dayo.careround.notificationservice.escalation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.*;

// The annotations really schedule both jobs, on the ladder's own pool, with reconciliation right at startup.
@Timeout(20)
class EscalationSchedulingTest {

    static final CountDownLatch polled = new CountDownLatch(1), reconciled = new CountDownLatch(1);
    static final AtomicReference<String> thread = new AtomicReference<>();

    @Configuration
    @EnableScheduling
    @Import({EscalationSchedulerConfig.class, EscalationProperties.class, EscalationTimer.class, EscalationWorker.class})
    static class Config {
        @Bean Clock clock() { return Clock.systemUTC(); }
        @Bean EscalationQueue queue() {
            EscalationQueue q = mock(EscalationQueue.class);
            when(q.due(any(Instant.class), anyInt())).thenAnswer(i -> {
                thread.set(Thread.currentThread().getName());
                polled.countDown();
                return List.<UUID>of();
            });
            return q;
        }
        @Bean EscalationLadder ladder() {
            EscalationLadder l = mock(EscalationLadder.class);
            when(l.openLadders(any())).thenAnswer(i -> { reconciled.countDown(); return List.of(); });
            return l;
        }
    }

    @Test
    void bothJobsRunOnTheDedicatedPool() throws Exception {
        try (var ignored = new AnnotationConfigApplicationContext(Config.class)) {
            polled.await();
            reconciled.await();
            assertThat(thread.get()).startsWith("escalation-");
        }
    }
}
