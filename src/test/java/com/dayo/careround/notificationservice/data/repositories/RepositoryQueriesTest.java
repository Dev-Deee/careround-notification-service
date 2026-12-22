package com.dayo.careround.notificationservice.data.repositories;

import com.dayo.careround.notificationservice.data.models.Alert;
import com.dayo.careround.notificationservice.data.models.Escalation;
import com.dayo.careround.notificationservice.data.models.HandledEvent;
import org.hibernate.SessionFactory;
import org.hibernate.cfg.Configuration;
import org.junit.jupiter.api.Test;
import org.springframework.data.jpa.repository.support.JpaRepositoryFactory;

import static org.assertj.core.api.Assertions.assertThatCode;

// Building the repositories validates every @Query and derived query against the entities. No database is contacted.
class RepositoryQueriesTest {

    @Test
    void alertAndEscalationQueriesAreValid() {
        Configuration cfg = new Configuration().addAnnotatedClass(Alert.class).addAnnotatedClass(Escalation.class)
                .addAnnotatedClass(HandledEvent.class)
                .setProperty("hibernate.dialect", "org.hibernate.dialect.PostgreSQLDialect")
                .setProperty("hibernate.boot.allow_jdbc_metadata_access", "false");
        try (SessionFactory sf = cfg.buildSessionFactory(); var em = sf.createEntityManager()) {
            JpaRepositoryFactory factory = new JpaRepositoryFactory(em);
            assertThatCode(() -> factory.getRepository(AlertRepository.class)).doesNotThrowAnyException();
            assertThatCode(() -> factory.getRepository(EscalationRepository.class)).doesNotThrowAnyException();
            assertThatCode(() -> factory.getRepository(HandledEventRepository.class)).doesNotThrowAnyException();
        }
    }
}
