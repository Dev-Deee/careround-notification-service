package com.dayo.careround.notificationservice.escalation;

import com.dayo.careround.notificationservice.data.repositories.AlertRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.List;

// Loads an event's alerts under row locks, always in id order, so acknowledgements, ladder steps and handled events
// cannot deadlock or overlap. Call inside a transaction that has not loaded any of these alerts yet.
@Component
@RequiredArgsConstructor
public class AlertGroups {

    private final AlertRepository alertRepository;

    public AlertGroup lock(String sourceEventId) {
        String sourceEvent = AlertGroup.sourceEventOf(sourceEventId);
        List<String> keys = AlertGroup.memberKeys(sourceEvent);
        // Twice: a copy committed while the first query waited for a lock is not in that query's snapshot.
        alertRepository.lockBySourceEventIds(keys);
        return new AlertGroup(sourceEvent, alertRepository.lockBySourceEventIds(keys));
    }
}
