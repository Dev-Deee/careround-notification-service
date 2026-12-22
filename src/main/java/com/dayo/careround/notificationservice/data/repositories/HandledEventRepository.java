package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.HandledEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

public interface HandledEventRepository extends JpaRepository<HandledEvent, String> {

    @Transactional
    @Modifying
    @Query("DELETE FROM HandledEvent h WHERE h.handledAt < :cutoff")
    int deleteHandledBefore(@Param("cutoff") Instant cutoff);
}
