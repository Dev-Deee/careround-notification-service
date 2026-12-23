package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.enums.NotificationChannel;
import com.dayo.careround.notificationservice.data.models.NotificationTemplate;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface NotificationTemplateRepository extends JpaRepository<NotificationTemplate, UUID> {
    Optional<NotificationTemplate> findByEventTypeAndLanguage(String eventType, String language);

    // First: a template entered twice must never stop a message.
    Optional<NotificationTemplate> findFirstByEventTypeAndLanguageAndChannelOrderById(String eventType, String language, NotificationChannel channel);
}
