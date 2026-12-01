package com.dayo.careround.notificationservice.escalation;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

// Redis ZSET: score = next escalation epoch-ms. ZREM is the claim, so several instances can poll the same key.
@Component
@RequiredArgsConstructor
public class RedisEscalationQueue implements EscalationQueue {

    private final StringRedisTemplate redis;
    private final EscalationProperties properties;

    @Override
    public void schedule(UUID alertPublicId, Instant at) {
        redis.opsForZSet().add(properties.getQueueKey(), alertPublicId.toString(), at.toEpochMilli());
    }

    @Override
    public void remove(UUID alertPublicId) {
        redis.opsForZSet().remove(properties.getQueueKey(), alertPublicId.toString());
    }

    @Override
    public List<UUID> due(Instant now, int limit) {
        Set<String> members = redis.opsForZSet()
                .rangeByScore(properties.getQueueKey(), Double.NEGATIVE_INFINITY, now.toEpochMilli(), 0, limit);
        return members == null ? List.of() : members.stream().map(UUID::fromString).toList();
    }

    @Override
    public boolean claim(UUID alertPublicId) {
        Long removed = redis.opsForZSet().remove(properties.getQueueKey(), alertPublicId.toString());
        return removed != null && removed == 1L;
    }
}
