package ua.obs.onboarding;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("onboarding.outbox")
record OutboxProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("obs.onboarding.events.v1") String topic,
        @DefaultValue("1s") Duration pollInterval,
        @DefaultValue("50") int batchSize,
        @DefaultValue("40s") Duration leaseDuration,
        @DefaultValue("10s") Duration publishTimeout,
        @DefaultValue("1s") Duration retryDelay,
        @DefaultValue("1m") Duration maxRetryDelay) {
    OutboxProperties {
        if (topic == null || !topic.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,248}")
                || topic.equals(".") || topic.equals("..")) {
            throw new IllegalArgumentException("onboarding.outbox.topic must be a valid Kafka topic");
        }
        if (batchSize < 1 || batchSize > 1000) {
            throw new IllegalArgumentException("onboarding.outbox.batch-size must be between 1 and 1000");
        }
        bounded(pollInterval, Duration.ofMillis(100), Duration.ofMinutes(1), "poll-interval");
        bounded(leaseDuration, Duration.ofSeconds(30), Duration.ofMinutes(5), "lease-duration");
        bounded(publishTimeout, Duration.ofSeconds(1), Duration.ofMinutes(1), "publish-timeout");
        bounded(retryDelay, Duration.ofMillis(100), Duration.ofMinutes(1), "retry-delay");
        bounded(maxRetryDelay, retryDelay, Duration.ofHours(1), "max-retry-delay");
        if (leaseDuration.compareTo(publishTimeout.multipliedBy(2).plusSeconds(5)) < 0) {
            throw new IllegalArgumentException("onboarding.outbox.lease-duration must cover twice publish-timeout plus 5s");
        }
    }

    private static void bounded(Duration value, Duration minimum, Duration maximum, String property) {
        if (value == null || value.compareTo(minimum) < 0 || value.compareTo(maximum) > 0) {
            throw new IllegalArgumentException("onboarding.outbox." + property + " is outside its supported range");
        }
    }
}
