package ua.obs.onboarding.opening;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Configuration of the authenticated bank integration, distinct from applicant sessions. */
@ConfigurationProperties("onboarding.opening.provider")
public record OpeningProviderSettings(boolean enabled, URI endpoint, String sslBundle,
        Duration timeout, int maxResponseBytes) {
    public OpeningProviderSettings {
        timeout = timeout == null ? Duration.ofSeconds(10) : timeout;
        maxResponseBytes = maxResponseBytes == 0 ? 32 * 1024 * 1024 : maxResponseBytes;
        if (enabled) {
            if (endpoint == null || !"https".equals(endpoint.getScheme()) || endpoint.getHost() == null
                    || endpoint.getUserInfo() != null || endpoint.getRawQuery() != null || endpoint.getFragment() != null)
                throw new IllegalArgumentException("OPENING_PROVIDER_REQUIRES_HTTPS_ENDPOINT");
            if (sslBundle == null || !sslBundle.matches("[a-z][a-z0-9-]{1,63}"))
                throw new IllegalArgumentException("OPENING_PROVIDER_REQUIRES_MTLS_BUNDLE");
            if (timeout.isZero() || timeout.isNegative() || timeout.compareTo(Duration.ofSeconds(15)) > 0)
                throw new IllegalArgumentException("OPENING_PROVIDER_TIMEOUT_OUT_OF_RANGE");
            if (maxResponseBytes < 1024 || maxResponseBytes > 32 * 1024 * 1024)
                throw new IllegalArgumentException("OPENING_PROVIDER_RESPONSE_LIMIT_OUT_OF_RANGE");
        }
    }

    @Override public String toString() { return "OpeningProviderSettings[REDACTED]"; }
}
