package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.enums.EscalationStatus;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface EscalationRepository extends JpaRepository<Escalation, UUID>, JpaSpecificationExecutor<Escalation> {

    boolean existsBySourceEventAndAutomaticTrue(String sourceEvent);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select e from Escalation e where e.sourceEvent = :sourceEvent and e.automatic = true and e.status = :status")
    List<Escalation> findAutomaticForUpdate(@Param("sourceEvent") String sourceEvent, @Param("status") EscalationStatus status);

    // Row lock so a resolve and an automatic resolve cannot both win.
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select e from Escalation e where e.publicId = :publicId")
    Optional<Escalation> findByPublicIdForUpdate(@Param("publicId") UUID publicId);

    Optional<Escalation> findFirstBySourceEventAndAutomaticTrue(String sourceEvent);
}
