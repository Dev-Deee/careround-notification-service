package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.Alert;
import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface AlertRepository extends JpaRepository<Alert, UUID> {
    Optional<Alert> findByPublicId(UUID publicId);
    boolean existsBySourceEventId(String sourceEventId);
    Optional<Alert> findBySourceEventId(String sourceEventId);
    List<Alert> findByAcknowledgedAtIsNull();

    // Row lock so two simultaneous acknowledgements cannot both "win" and both publish.
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select a from Alert a where a.publicId = :publicId")
    Optional<Alert> findByPublicIdForUpdate(@Param("publicId") UUID publicId);

    // Ward replay: ward alerts only (targeted alerts are not ward alerts even when they carry a wardId).
    List<Alert> findByWardIdAndTargetUserIdIsNullAndCreatedAtGreaterThanEqualOrderByCreatedAtDesc(UUID wardId, Instant since, Pageable page);

    List<Alert> findByWardIdAndTargetUserIdIsNullAndCreatedAtGreaterThanEqualAndAcknowledgedAtIsNullOrderByCreatedAtDesc(UUID wardId, Instant since, Pageable page);

    List<Alert> findByTargetUserIdAndCreatedAtGreaterThanEqualOrderByCreatedAtDesc(UUID targetUserId, Instant since, Pageable page);

    List<Alert> findByTargetUserIdAndCreatedAtGreaterThanEqualAndAcknowledgedAtIsNullOrderByCreatedAtDesc(UUID targetUserId, Instant since, Pageable page);

    List<Alert> findByWardUnresolvedTrueAndAcknowledgedAtIsNullOrderByCreatedAtDesc(Pageable page);

    // Alerts whose ladder is still open (null requiresAck/escalationLevel = rows from before those columns), within the
    // backfill guard: created since cutoff, or already at level 1 with a next step due since cutoff.
    @Query("""
            select a from Alert a where a.acknowledgedAt is null and a.escalationStoppedAt is null and a.escalatedFrom is null
            and (a.requiresAck is null or a.requiresAck = true) and (a.escalationLevel is null or a.escalationLevel < 2)
            and (a.createdAt >= :cutoff or (a.escalationLevel = 1 and a.nextEscalationAt >= :cutoff))
            order by a.createdAt""")
    List<Alert> findOpenLadders(@Param("cutoff") Instant cutoff);

    @Query("""
            select count(a) from Alert a where a.acknowledgedAt is null and a.escalationStoppedAt is null and a.escalatedFrom is null
            and (a.requiresAck is null or a.requiresAck = true) and (a.escalationLevel is null or a.escalationLevel < 2)""")
    long countOpenLadders();
}
