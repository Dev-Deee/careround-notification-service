package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.HandledEvent;
import org.springframework.data.jpa.repository.JpaRepository;

public interface HandledEventRepository extends JpaRepository<HandledEvent, String> {
}
