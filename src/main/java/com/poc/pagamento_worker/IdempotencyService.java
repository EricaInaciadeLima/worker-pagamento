package com.poc.pagamento_worker;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.UUID;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;


@Service
public class IdempotencyService {
    private static final String PREFIX = "payment-worker:idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redisTemplate;

    public IdempotencyService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public boolean tryAcquire(UUID eventId) {
        String key = key(eventId);

        Boolean acquired = redisTemplate.opsForValue()
                .setIfAbsent(key, "PROCESSING", TTL);

        return Boolean.TRUE.equals(acquired);
    }

    public void markAsProcessed(UUID eventId) {
        redisTemplate.opsForValue()
                .set(key(eventId), "PROCESSED", TTL);
    }

    public void release(UUID eventId) {
        redisTemplate.delete(key(eventId));
    }
    private String key(UUID eventId) {
        return PREFIX + eventId;
    }
}