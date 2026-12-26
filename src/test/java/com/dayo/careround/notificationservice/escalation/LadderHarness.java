package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.HandledEvent;
import com.dayo.careround.notificationservice.data.models.enums.AlertSeverity;
import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import com.dayo.careround.notificationservice.data.repositories.AlertRepository;
import com.dayo.careround.notificationservice.data.repositories.EscalationRepository;
import com.dayo.careround.notificationservice.data.repositories.HandledEventRepository;
import com.dayo.careround.notificationservice.dto.message.AlertMessage;
import com.dayo.careround.notificationservice.grpc.ChargeNurseClient;
import com.dayo.careround.notificationservice.security.CareRoundPrincipal;
import com.dayo.careround.notificationservice.services.AlertPublisher;
import com.dayo.careround.notificationservice.services.AlertQueryService;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

// The ladder over in-memory repositories, a controllable clock and an in-memory queue. A lock held for the whole
// "transaction" stands in for the row lock. Nothing waits for real time.
class LadderHarness {

    static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    static class TestClock extends Clock {
        volatile Instant now = T0;
        void plusSeconds(long s) { now = now.plusSeconds(s); }
        public ZoneId getZone() { return ZoneOffset.UTC; }
        public Clock withZone(ZoneId z) { return this; }
        public Instant instant() { return now; }
    }

    static class MemoryQueue implements EscalationQueue {
        final Map<UUID, Instant> members = new ConcurrentHashMap<>();
        volatile boolean down, claimDown, scheduleDown;
        private void check() { if (down) throw new IllegalStateException("redis down"); }
        public void schedule(UUID id, Instant at) { check(); if (scheduleDown) throw new IllegalStateException("redis down"); members.put(id, at); }
        public void remove(UUID id) { check(); members.remove(id); }
        public List<UUID> due(Instant now, int limit) {
            check();
            return members.entrySet().stream().filter(e -> !e.getValue().isAfter(now))
                    .sorted(Comparator.comparing(Map.Entry::getValue)).limit(limit).map(Map.Entry::getKey).toList();
        }
        public boolean claim(UUID id) { check(); if (claimDown) throw new IllegalStateException("redis down"); return members.remove(id) != null; }
    }

    private final ReentrantLock rowLock = new ReentrantLock();
    private final PlatformTransactionManager txManager = new AbstractPlatformTransactionManager() {
        protected Object doGetTransaction() { return new Object(); }
        protected void doBegin(Object t, TransactionDefinition d) { rowLock.lock(); }
        protected void doCommit(DefaultTransactionStatus s) { rowLock.unlock(); }
        protected void doRollback(DefaultTransactionStatus s) { rowLock.unlock(); }
    };

    final TestClock clock = new TestClock();
    final MemoryQueue queue = new MemoryQueue();
    final EscalationProperties properties = new EscalationProperties();
    final TransactionTemplate tx = new TransactionTemplate(txManager);
    final AlertRepository alerts = mock(AlertRepository.class);
    final EscalationRepository escalations = mock(EscalationRepository.class, withSettings().stubOnly());
    final ChargeNurseClient charge = mock(ChargeNurseClient.class);
    final AlertPublisher publisher = mock(AlertPublisher.class, withSettings().stubOnly());
    final Map<UUID, Alert> alertRows = new ConcurrentHashMap<>();
    final List<Escalation> escalationRows = new CopyOnWriteArrayList<>();
    final List<AlertMessage> published = new CopyOnWriteArrayList<>();
    final EscalationTimer timer = new EscalationTimer(queue, Runnable::run);
    final HandledEventRepository handledEvents = mock(HandledEventRepository.class, withSettings().stubOnly());
    final Map<String, HandledEvent> handledRows = new ConcurrentHashMap<>();
    final AlertGroups groups = new AlertGroups(alerts);
    final EscalationLadder ladder = new EscalationLadder(alerts, groups, escalations, charge, publisher, timer, tx, properties, clock);
    final HandledEventService handled = new HandledEventService(handledEvents, alerts, groups, ladder, tx, clock);
    final AlertQueryService query = new AlertQueryService(alerts, publisher, groups, ladder, escalations);
    final ChargeAlertHandover handover = new ChargeAlertHandover(alerts, groups, charge, publisher, tx, clock);
    final EscalationWorker worker = new EscalationWorker(queue, ladder, timer, properties, clock);

    final UUID ward = UUID.randomUUID(), chargeNurse = UUID.randomUUID(), doctor = UUID.randomUUID(), nurse = UUID.randomUUID(), task = UUID.randomUUID(),
            patient = UUID.randomUUID();

    LadderHarness() {
        when(alerts.findByPublicId(any())).thenAnswer(i -> Optional.ofNullable(alertRows.get(i.<UUID>getArgument(0))));
        when(alerts.findSourceEventIdByPublicId(any())).thenAnswer(i -> Optional.ofNullable(alertRows.get(i.<UUID>getArgument(0))).map(Alert::getSourceEventId));
        when(alerts.lockBySourceEventIds(any())).thenAnswer(i -> alertRows.values().stream()
                .filter(a -> i.<java.util.Collection<String>>getArgument(0).contains(a.getSourceEventId())).toList());
        when(alerts.findSourceEventIdsByTask(any(), any())).thenAnswer(i -> alertRows.values().stream()
                .filter(a -> i.getArgument(0).equals(a.getTaskPublicId()) && i.<java.util.Collection<AlertType>>getArgument(1).contains(a.getType()))
                .map(Alert::getSourceEventId).toList());
        // The same conditions as the JPQL.
        when(alerts.findUnresolvedSourceEventIdsByPatient(any(), any())).thenAnswer(i -> alertRows.values().stream()
                .filter(a -> i.getArgument(0).equals(a.getPatientId()) && a.getResolvedAt() == null && !Boolean.FALSE.equals(a.getRequiresAck())
                        && i.<java.util.Collection<AlertType>>getArgument(1).contains(a.getType()))
                .map(Alert::getSourceEventId).toList());
        when(handledEvents.existsById(any())).thenAnswer(i -> handledRows.containsKey(i.<String>getArgument(0)));
        when(handledEvents.findById(any())).thenAnswer(i -> Optional.ofNullable(handledRows.get(i.<String>getArgument(0))));
        when(handledEvents.saveAndFlush(any())).thenAnswer(i -> {
            handledRows.putIfAbsent(i.<HandledEvent>getArgument(0).getMatchKey(), i.getArgument(0));
            return i.getArgument(0);
        });
        when(alerts.findBySourceEventId(any())).thenAnswer(i -> bySource(i.getArgument(0)));
        when(alerts.existsBySourceEventId(any())).thenAnswer(i -> bySource(i.getArgument(0)).isPresent());
        when(alerts.save(any())).thenAnswer(i -> store(i.getArgument(0)));
        when(alerts.saveAndFlush(any())).thenAnswer(i -> store(i.getArgument(0)));
        when(alerts.findOpenChargeNurseAlerts(any())).thenAnswer(i -> alertRows.values().stream()
                .filter(a -> a.getTargetUserId() != null && a.getWardId() != null && a.getAcknowledgedAt() == null && a.getResolvedAt() == null
                        && !a.getCreatedAt().isBefore(i.getArgument(0)) && (a.getEscalatedFrom() != null || a.getSourceEventId().endsWith(":charge"))).toList());
        when(escalations.findFirstBySourceEventAndAutomaticTrue(any())).thenAnswer(i -> escalationRows.stream()
                .filter(e -> Boolean.TRUE.equals(e.getAutomatic()) && i.getArgument(0).equals(e.getSourceEvent())).findFirst());
        // The same conditions as the JPQL, including the cutoff.
        when(alerts.findOpenLadders(any())).thenAnswer(i -> alertRows.values().stream().filter(EscalationLadder::isOpen)
                .filter(a -> inGuard(a, i.getArgument(0))).sorted(Comparator.comparing(Alert::getCreatedAt)).toList());
        when(alerts.countOpenLadders()).thenAnswer(i -> alertRows.values().stream().filter(EscalationLadder::isOpen).count());
        when(escalations.save(any())).thenAnswer(i -> {
            Escalation e = i.getArgument(0);
            if (!escalationRows.contains(e)) escalationRows.add(e);
            return e;
        });
        when(escalations.existsBySourceEventAndAutomaticTrue(any())).thenAnswer(i -> escalationRows.stream()
                .anyMatch(e -> Boolean.TRUE.equals(e.getAutomatic()) && i.getArgument(0).equals(e.getSourceEvent())));
        when(escalations.findAutomaticForUpdate(any(), any())).thenAnswer(i -> escalationRows.stream()
                .filter(e -> Boolean.TRUE.equals(e.getAutomatic()) && i.getArgument(0).equals(e.getSourceEvent())
                        && e.getStatus() == i.<EscalationStatus>getArgument(1)).toList());
        doAnswer(i -> published.add(i.getArgument(0))).when(publisher).publishAfterCommit(any());
        when(charge.activeChargeNurse(ward)).thenReturn(Optional.of(chargeNurse));
    }

    // As findOpenLadders: alerts inside the guard, and every ladder already at level 1.
    private static boolean inGuard(Alert a, Instant cutoff) {
        return !a.getCreatedAt().isBefore(cutoff) || a.levelOrZero() == 1;
    }

    private Alert store(Alert a) {
        alertRows.put(a.getPublicId(), a);
        return a;
    }

    Optional<Alert> bySource(String source) {
        return alertRows.values().stream().filter(a -> a.getSourceEventId().equals(source)).findFirst();
    }

    Alert raise(String source, UUID target, boolean requiresAck, UUID wardId) {
        Alert a = new Alert();
        a.setType(source.startsWith("medication-overdue") ? AlertType.MEDICATION_OVERDUE
                : source.startsWith("medication-administered") ? AlertType.MEDICATION_ADMINISTERED
                : source.startsWith("task") ? AlertType.TASK_OVERDUE : AlertType.PATIENT_EMERGENCY_DECLARED);
        if (!source.startsWith("emergency")) a.setTaskPublicId(task);
        a.setSourceEventId(source);
        a.setWardId(wardId);
        a.setPatientId(patient);
        a.setTargetUserId(target);
        a.setSeverity(AlertSeverity.HIGH);
        a.setRequiresAck(requiresAck);
        tx.executeWithoutResult((TransactionStatus s) -> { ladder.start(a); alerts.saveAndFlush(a); });
        return a;
    }

    Alert wardAlert() { return raise("emergency-declared-1", null, true, ward); }

    // The real acknowledge, in a transaction as its @Transactional proxy would run it.
    void acknowledge(Alert a, UUID actor) {
        acknowledge(a, new CareRoundPrincipal(actor, "NURSE", null, ward));
    }

    void acknowledge(Alert a, CareRoundPrincipal who) {
        tx.executeWithoutResult(s -> query.acknowledge(a.getPublicId(), who));
    }

    void tick(long seconds) {
        clock.plusSeconds(seconds);
        worker.poll();
    }

    Alert copyOf(Alert a) { return bySource(a.getSourceEventId() + ":escalation-1").orElseThrow(); }

    List<AlertMessage> published(String kind) { return published.stream().filter(m -> m.kind().equals(kind)).toList(); }

    static long minutes(long m) { return Duration.ofMinutes(m).toSeconds(); }
}
