package com.mdahamed.urlshortener.ratelimit;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Simple thread-safe token bucket. One instance per API client key.
 * Tokens refill continuously (lazily, on access) at capacity/refillPeriod rate.
 */
public class TokenBucket {

    private final long capacity;
    private final long refillPeriodMillis;
    private final AtomicLong availableTokens;
    private final AtomicLong lastRefillTimestamp;

    public TokenBucket(long capacity, long refillPeriodMillis) {
        this.capacity = capacity;
        this.refillPeriodMillis = refillPeriodMillis;
        this.availableTokens = new AtomicLong(capacity);
        this.lastRefillTimestamp = new AtomicLong(System.currentTimeMillis());
    }

    public synchronized boolean tryConsume() {
        refill();
        if (availableTokens.get() > 0) {
            availableTokens.decrementAndGet();
            return true;
        }
        return false;
    }

    private void refill() {
        long now = System.currentTimeMillis();
        long last = lastRefillTimestamp.get();
        long elapsed = now - last;
        if (elapsed <= 0) {
            return;
        }
        double refillRatePerMs = (double) capacity / refillPeriodMillis;
        long tokensToAdd = (long) (elapsed * refillRatePerMs);
        if (tokensToAdd > 0) {
            long newValue = Math.min(capacity, availableTokens.get() + tokensToAdd);
            availableTokens.set(newValue);
            lastRefillTimestamp.set(now);
        }
    }
}
