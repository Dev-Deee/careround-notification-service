package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.services.AlertService;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

// The alerts of one source event: its originals (one per recipient) and their level-1 copies. The ladder belongs to
// the event, not to each alert: one level, one set of timers, one escalation.
public class AlertGroup {

    public static final String LEVEL_1_SUFFIX = ":escalation-1";

    private final String sourceEvent;
    private final List<Alert> alerts;

    AlertGroup(String sourceEvent, List<Alert> alerts) {
        this.sourceEvent = sourceEvent;
        this.alerts = alerts;
    }

    // The event's own key: sourceEventId without the copy and recipient suffixes.
    public static String sourceEventOf(String sourceEventId) {
        String s = strip(sourceEventId, LEVEL_1_SUFFIX);
        String withoutDoctor = strip(s, AlertService.PRESCRIBER);
        return withoutDoctor.equals(s) ? strip(s, AlertService.CHARGE_NURSE) : withoutDoctor;
    }

    // Every sourceEventId the event's alerts can have. A fixed set, so no grouping column is needed on older rows.
    static List<String> memberKeys(String sourceEvent) {
        List<String> originals = List.of(sourceEvent, sourceEvent + AlertService.PRESCRIBER, sourceEvent + AlertService.CHARGE_NURSE);
        return java.util.stream.Stream.concat(originals.stream(), originals.stream().map(k -> k + LEVEL_1_SUFFIX)).toList();
    }

    private static String strip(String s, String suffix) {
        return s.endsWith(suffix) ? s.substring(0, s.length() - suffix.length()) : s;
    }

    public String sourceEvent() {
        return sourceEvent;
    }

    public List<Alert> all() {
        return alerts;
    }

    public Optional<Alert> find(UUID publicId) {
        return alerts.stream().filter(a -> a.getPublicId().equals(publicId)).findFirst();
    }

    // Oldest first; the prescriber before the charge nurse if raised in the same instant.
    public List<Alert> originals() {
        return alerts.stream().filter(a -> a.getEscalatedFrom() == null)
                .sorted(Comparator.comparing(Alert::getCreatedAt)
                        .thenComparing(Alert::getSourceEventId, Comparator.reverseOrder())).toList();
    }

    public List<Alert> copiesOf(Alert original) {
        return alerts.stream().filter(a -> original.getPublicId().equals(a.getEscalatedFrom())).toList();
    }

    public int level() {
        return originals().stream().mapToInt(Alert::levelOrZero).max().orElse(0);
    }

    // The original the ladder is measured by: the oldest of those that have climbed furthest.
    public Alert lead() {
        int level = level();
        return originals().stream().filter(a -> a.levelOrZero() == level).findFirst().orElseThrow();
    }

    // The alert the admins were told about (level 2), or null if the event never reached them.
    public UUID escalatedAlertId() {
        return level() == 2 ? lead().getPublicId() : null;
    }

    // An original that stopped the ladder, if any (acknowledged alone = acknowledged before ladders recorded their stop).
    public Optional<Alert> stopped() {
        return originals().stream().filter(a -> a.getEscalationStoppedAt() != null || a.getAcknowledgedAt() != null).findFirst();
    }

    // Nobody of the ward has answered: only an administrator, who is phoning them.
    public boolean onlyAdminAnswered() {
        return alerts.stream().allMatch(a -> a.getAcknowledgedAt() == null)
                && originals().stream().anyMatch(a -> a.getAdminAnsweredAt() != null);
    }

    // One taken back unanswered, because charge had moved on, no longer reaches them.
    public boolean hasRecipient(UUID userId) {
        return alerts.stream().anyMatch(a -> userId.equals(a.getTargetUserId()) && (a.getResolvedAt() == null || a.getAcknowledgedAt() != null));
    }
}
