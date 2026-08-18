package com.mdahamed.urlshortener.ratelimit;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Per-API-key rate limiting using an in-memory token bucket per key.
 *
 * Trade-off: this is process-local, not distributed. On a multi-instance
 * deployment each instance enforces its own bucket, so the effective global
 * rate limit is (perInstanceLimit * instanceCount). Documented in
 * docs/testing-and-tradeoffs.md. A production hardening step would back
 * this with Redis (e.g. Bucket4j + Redis) for a shared limit.
 */
@Component
public class RateLimiterService {

    private final Cache<String, TokenBucket> buckets;
    private final long capacity;
    private final long refillPeriodMillis;

    public RateLimiterService(
            @Value("${app.rate-limit.capacity:60}") long capacity,
            @Value("${app.rate-limit.refill-period-seconds:60}") long refillPeriodSeconds) {
        this.capacity = capacity;
        this.refillPeriodMillis = Duration.ofSeconds(refillPeriodSeconds).toMillis();
        this.buckets = Caffeine.newBuilder()
                .maximumSize(50_000)
                .expireAfterAccess(Duration.ofMinutes(30))
                .build();
    }

    public boolean tryConsume(String clientKey) {
        TokenBucket bucket = buckets.get(clientKey, k -> new TokenBucket(capacity, refillPeriodMillis));
        return bucket.tryConsume();
    }
}
