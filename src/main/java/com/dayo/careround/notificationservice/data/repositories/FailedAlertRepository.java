package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.FailedAlert;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface FailedAlertRepository extends JpaRepository<FailedAlert, UUID> {
    boolean existsBySourceEventId(String sourceEventId);
}
