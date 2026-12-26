package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface AlertRepository extends JpaRepository<Alert, UUID> {
    Optional<Alert> findByPublicId(UUID publicId);

    List<Alert> findByPublicIdIn(Collection<UUID> publicIds);
    boolean existsBySourceEventId(String sourceEventId);
    Optional<Alert> findBySourceEventId(String sourceEventId);
    List<Alert> findByAcknowledgedAtIsNull();

    // The key only, without loading the entity: it must not be in the session before its row is locked.
    @Query("select a.sourceEventId from Alert a where a.publicId = :publicId")
    Optional<String> findSourceEventIdByPublicId(@Param("publicId") UUID publicId);

    @Query("select a.sourceEventId from Alert a where a.taskPublicId = :task and a.type in :types")
    List<String> findSourceEventIdsByTask(@Param("task") UUID task, @Param("types") Collection<AlertType> types);

    // The patient's unresolved alerts of these types (PATIENT_DISCHARGED stops the overdue ones, never an emergency).
    @Query("""
            select a.sourceEventId from Alert a where a.patientId = :patient and a.resolvedAt is null
            and (a.requiresAck is null or a.requiresAck = true)
            and a.type in :types""")
    List<String> findUnresolvedSourceEventIdsByPatient(@Param("patient") UUID patient, @Param("types") Collection<AlertType> types);

    // Unanswered alerts for a ward's charge nurse: her own copy of a late medicine, or a step up the ladder.
    @Query("""
            select a from Alert a where a.targetUserId is not null and a.wardId is not null and a.acknowledgedAt is null
            and a.resolvedAt is null and a.createdAt >= :since and (a.escalatedFrom is not null or a.sourceEventId like '%:charge')
            order by a.createdAt""")
    List<Alert> findOpenChargeNurseAlerts(@Param("since") Instant since);

    // Row locks, always in the same order. Serialises acknowledgements, ladder steps and handled events of one event.
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select a from Alert a where a.sourceEventId in :keys order by a.id")
    List<Alert> lockBySourceEventIds(@Param("keys") Collection<String> keys);

    // Ward replay: ward alerts only (targeted alerts are not ward alerts even when they carry a wardId).
    List<Alert> findByWardIdAndTargetUserIdIsNullAndCreatedAtGreaterThanEqualOrderByCreatedAtDesc(UUID wardId, Instant since, Pageable page);

    List<Alert> findByWardIdAndTargetUserIdIsNullAndCreatedAtGreaterThanEqualAndAcknowledgedAtIsNullOrderByCreatedAtDesc(UUID wardId, Instant since, Pageable page);

    List<Alert> findByTargetUserIdAndCreatedAtGreaterThanEqualOrderByCreatedAtDesc(UUID targetUserId, Instant since, Pageable page);

    List<Alert> findByTargetUserIdAndCreatedAtGreaterThanEqualAndAcknowledgedAtIsNullOrderByCreatedAtDesc(UUID targetUserId, Instant since, Pageable page);

    // Still waiting for an answer, however old, the most serious first (null requiresAck = rows from before that column).
    @Query("""
            select a from Alert a where a.wardId = :ward and a.targetUserId is null and a.acknowledgedAt is null and a.resolvedAt is null
            and (a.requiresAck is null or a.requiresAck = true)
            order by case when a.severity is null or a.severity = com.dayo.careround.notificationservice.data.models.enums.AlertSeverity.CRITICAL then 0 else 1 end, a.createdAt desc""")
    List<Alert> findOpenOfWard(@Param("ward") UUID ward, Pageable page);

    @Query("""
            select a from Alert a where a.targetUserId = :user and a.acknowledgedAt is null and a.resolvedAt is null
            and (a.requiresAck is null or a.requiresAck = true)
            order by case when a.severity is null or a.severity = com.dayo.careround.notificationservice.data.models.enums.AlertSeverity.CRITICAL then 0 else 1 end, a.createdAt desc""")
    List<Alert> findOpenOfUser(@Param("user") UUID user, Pageable page);

    List<Alert> findByWardUnresolvedTrueAndAcknowledgedAtIsNullOrderByCreatedAtDesc(Pageable page);

    // Alerts whose ladder is still open (null requiresAck/escalationLevel = rows from before those columns), within the
    // backfill guard: created since cutoff, or already at level 1 with a next step due since cutoff.
    @Query("""
            select a from Alert a where a.acknowledgedAt is null and a.escalationStoppedAt is null and a.escalatedFrom is null
            and (a.requiresAck is null or a.requiresAck = true) and (a.escalationLevel is null or a.escalationLevel < 2)
            and (a.createdAt >= :cutoff or a.escalationLevel = 1)
            order by a.createdAt""")
    List<Alert> findOpenLadders(@Param("cutoff") Instant cutoff);

    @Query("""
            select count(a) from Alert a where a.acknowledgedAt is null and a.escalationStoppedAt is null and a.escalatedFrom is null
            and (a.requiresAck is null or a.requiresAck = true) and (a.escalationLevel is null or a.escalationLevel < 2)""")
    long countOpenLadders();
}
