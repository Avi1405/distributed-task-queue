package com.avinash.taskqueue.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "task-queue")
public record TaskQueueProperties(
        int maxAttempts,
        Duration retryBaseDelay,
        Duration retryMaxDelay,
        double retryJitter,
        Duration leaseDuration,
        Duration maxLeaseDuration,
        Duration idempotencyRetention,
        int recoveryBatchSize,
        long recoveryIntervalMs) {
    private static final Duration MAX_DURATION = Duration.ofDays(365);

    public TaskQueueProperties {
        requireDuration(retryBaseDelay, "retry-base-delay");
        requireDuration(retryMaxDelay, "retry-max-delay");
        requireDuration(leaseDuration, "lease-duration");
        requireDuration(maxLeaseDuration, "max-lease-duration");
        requireDuration(idempotencyRetention, "idempotency-retention");
        if (maxAttempts < 1 || retryBaseDelay.compareTo(retryMaxDelay) > 0
                || !Double.isFinite(retryJitter) || retryJitter < 0 || retryJitter > 1
                || leaseDuration.compareTo(maxLeaseDuration) > 0
                || recoveryBatchSize < 1 || recoveryBatchSize > 1000 || recoveryIntervalMs < 1) {
            throw new IllegalArgumentException("Invalid task-queue configuration");
        }
    }

    private static void requireDuration(Duration duration, String name) {
        if (duration == null || duration.compareTo(Duration.ofMillis(1)) < 0
                || duration.compareTo(MAX_DURATION) > 0) {
            throw new IllegalArgumentException(name + " must be between 1ms and 365 days");
        }
    }
}
