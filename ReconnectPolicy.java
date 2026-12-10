package com.example.ble;

import java.util.concurrent.ThreadLocalRandom;

/** Immutable bounded exponential-backoff policy with +/-20% jitter. */
public final class ReconnectPolicy {
    private final int maxRetries;
    private final long initialDelayMs;
    private final long maxDelayMs;

    private ReconnectPolicy(int maxRetries, long initialDelayMs, long maxDelayMs) {
        this.maxRetries = maxRetries;
        this.initialDelayMs = initialDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    /** Never reconnect automatically. */
    public static ReconnectPolicy none() { return new ReconnectPolicy(0, 0, 0); }

    /**
     * @param maxRetries consecutive failed attempts tolerated before giving up (reset on success)
     * @param initialDelayMs delay before the first retry (doubles each time)
     * @param maxDelayMs cap for the delay
     */
    public static ReconnectPolicy exponential(int maxRetries, long initialDelayMs, long maxDelayMs) {
        if (maxRetries < 0 || initialDelayMs <= 0 || maxDelayMs < initialDelayMs)
            throw new IllegalArgumentException("bad reconnect policy");
        return new ReconnectPolicy(maxRetries, initialDelayMs, maxDelayMs);
    }

    public int maxRetries() { return maxRetries; }

    /** @param attemptIndex 0 for the first retry */
    long delayMillis(int attemptIndex) {
        long d = initialDelayMs << Math.min(attemptIndex, 20);
        d = Math.min(d <= 0 ? maxDelayMs : d, maxDelayMs);
        double jitter = 0.8 + ThreadLocalRandom.current().nextDouble() * 0.4;
        return (long) (d * jitter);
    }
}
