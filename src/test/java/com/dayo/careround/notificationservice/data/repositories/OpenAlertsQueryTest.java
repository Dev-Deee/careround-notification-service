package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.enums.AlertSeverity;
import com.dayo.careround.notificationservice.data.models.enums.AlertType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.PageRequest;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

// Needs the test database, like NotificationServiceApplicationTests. Rolled back.
@SpringBootTest
@Transactional
class OpenAlertsQueryTest {

    private static final PageRequest CAP = PageRequest.of(0, 200);
    @Autowired
    private AlertRepository alerts;
    private final UUID ward = UUID.randomUUID(), user = UUID.randomUUID();

    private UUID saved(Consumer<Alert> change) {
        Alert a = new Alert();
        a.setSourceEventId("open-alerts-test-" + UUID.randomUUID());
        a.setType(AlertType.MEDICATION_OVERDUE);
        a.setWardId(ward);
        a.setPatientId(UUID.randomUUID());
        a.setSeverity(AlertSeverity.CRITICAL);
        a.setRequiresAck(true);
        change.accept(a);
        return alerts.saveAndFlush(a).getPublicId();
    }

    @Test
    void whatStillWaitsIsFoundHoweverOldAndTheMostSeriousFirst() {
        UUID high = saved(a -> a.setSeverity(AlertSeverity.HIGH));
        UUID old = saved(a -> a.setCreatedAt(Instant.now().minus(9, ChronoUnit.DAYS)));
        UUID beforeTheColumns = saved(a -> {
            a.setCreatedAt(Instant.now().minus(30, ChronoUnit.DAYS));
            a.setSeverity(null);
            a.setRequiresAck(null);
        });
        saved(a -> a.setAcknowledgedAt(Instant.now()));
        saved(a -> a.setResolvedAt(Instant.now()));
        saved(a -> a.setRequiresAck(false));
        saved(a -> a.setTargetUserId(user));
        saved(a -> a.setWardId(UUID.randomUUID()));
        assertThat(alerts.findOpenOfWard(ward, CAP)).extracting(Alert::getPublicId).containsExactly(old, beforeTheColumns, high);
    }

    @Test
    void aPersonFindsOnlyTheirOwn() {
        UUID mine = saved(a -> {
            a.setTargetUserId(user);
            a.setCreatedAt(Instant.now().minus(3, ChronoUnit.DAYS));
        });
        saved(a -> a.setTargetUserId(UUID.randomUUID()));
        saved(a -> {
            a.setTargetUserId(user);
            a.setRequiresAck(false);
            a.setSeverity(AlertSeverity.INFO);
        });
        assertThat(alerts.findOpenOfUser(user, CAP)).extracting(Alert::getPublicId).containsExactly(mine);
    }
}
