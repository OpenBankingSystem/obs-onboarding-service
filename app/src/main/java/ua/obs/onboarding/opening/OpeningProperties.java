package ua.obs.onboarding.opening;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("onboarding.opening")
public record OpeningProperties(boolean enabled, String encryptionKey, Duration sessionLifetime, Duration otpLifetime,
        int otpMaximumAttempts, int maximumDocumentBytes, List<String> currencies, List<String> tariffs) {
    public OpeningProperties {
        sessionLifetime = sessionLifetime == null ? Duration.ofHours(2) : sessionLifetime;
        otpLifetime = otpLifetime == null ? Duration.ofMinutes(5) : otpLifetime;
        otpMaximumAttempts = otpMaximumAttempts == 0 ? 5 : otpMaximumAttempts;
        maximumDocumentBytes = maximumDocumentBytes == 0 ? 5 * 1024 * 1024 : maximumDocumentBytes;
        currencies = currencies == null ? List.of("UAH", "USD", "EUR") : List.copyOf(currencies);
        tariffs = tariffs == null ? List.of("STANDARD") : List.copyOf(tariffs);
        if (sessionLifetime.isNegative() || sessionLifetime.isZero() || sessionLifetime.compareTo(Duration.ofHours(24)) > 0
                || otpLifetime.isNegative() || otpLifetime.isZero() || otpLifetime.compareTo(Duration.ofMinutes(10)) > 0
                || otpMaximumAttempts < 1 || otpMaximumAttempts > 10 || maximumDocumentBytes < 1 || maximumDocumentBytes > 5 * 1024 * 1024
                || currencies.isEmpty() || currencies.stream().anyMatch(c -> !c.matches("[A-Z]{3}"))
                || tariffs.isEmpty() || tariffs.stream().anyMatch(t -> !t.matches("[A-Z][A-Z0-9_-]{0,63}")))
            throw new IllegalArgumentException("INVALID_OPENING_CONFIGURATION");
    }
    @Override public String toString() { return "OpeningProperties[REDACTED]"; }
}
