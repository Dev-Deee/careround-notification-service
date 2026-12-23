package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.SentNotification;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

public interface SentNotificationRepository extends JpaRepository<SentNotification, UUID>, JpaSpecificationExecutor<SentNotification> {
    boolean existsByIdempotencyKey(String idempotencyKey);

    // Two admins resending at once: the second waits here, then sees SENT.
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select n from SentNotification n where n.id = :id")
    Optional<SentNotification> findForResend(@Param("id") UUID id);
}
