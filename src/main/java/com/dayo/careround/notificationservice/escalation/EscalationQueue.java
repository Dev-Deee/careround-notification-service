package com.dayo.careround.notificationservice.escalation;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

// Timer index of open ladders (member = alert publicId). It may lose data (Redis without persistence): reconciliation
// rebuilds it from Postgres, and every step re-checks the alert row, so stale or missing entries are harmless.
public interface EscalationQueue {

    void schedule(UUID alertPublicId, Instant at);

    void remove(UUID alertPublicId);

    // Members whose time has come, oldest first, at most limit.
    List<UUID> due(Instant now, int limit);

    // Atomic claim: true for exactly one caller per scheduled member.
    boolean claim(UUID alertPublicId);
}
