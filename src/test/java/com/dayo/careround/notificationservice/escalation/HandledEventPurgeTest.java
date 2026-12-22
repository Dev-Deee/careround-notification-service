package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.repositories.HandledEventRepository;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class HandledEventPurgeTest {

    private final HandledEventRepository repo = mock(HandledEventRepository.class);
    private final Instant now = Instant.parse("2026-12-22T10:00:00Z");
    private final HandledEventPurge purge = new HandledEventPurge(repo, Clock.fixed(now, ZoneOffset.UTC));

    @Test
    void deletesRowsOlderThanTheRetentionOnly() {
        when(repo.deleteHandledBefore(any())).thenReturn(3);
        purge.setRetentionDays(7);
        purge.purge();
        verify(repo).deleteHandledBefore(Instant.parse("2026-12-15T10:00:00Z"));
    }

    @Test
    void aFailureIsLoggedAndRetriedNextRun() {
        when(repo.deleteHandledBefore(any())).thenThrow(new IllegalStateException("db down"));
        purge.setRetentionDays(7);
        purge.purge(); // does not throw: the scheduler keeps the job
        verify(repo).deleteHandledBefore(any());
    }

    @Test
    void refusesARetentionThatWouldDeleteEverything() {
        assertThatThrownBy(() -> purge.purgeOlderThan(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        purge.setRetentionDays(0);
        purge.purge();
        verifyNoInteractions(repo);
    }

    @Test
    void returnsTheCount() {
        when(repo.deleteHandledBefore(any())).thenReturn(5);
        assertThat(purge.purgeOlderThan(Duration.ofDays(7))).isEqualTo(5);
    }
}
