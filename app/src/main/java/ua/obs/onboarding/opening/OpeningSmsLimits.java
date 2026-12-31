package ua.obs.onboarding.opening;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Codes sent to phones that nobody has confirmed yet. One sender may not try many numbers, and the totals cap what
 * many senders together can cost the bank. Limits per phone number are fixed in {@link OpeningStore}.
 */
@ConfigurationProperties("onboarding.opening.sms")
public record OpeningSmsLimits(int addressPerHour, int addressPerDay, int totalPerHour, int totalPerDay) {
    public OpeningSmsLimits {
        if (addressPerHour < 1 || addressPerDay < addressPerHour || totalPerHour < addressPerHour || totalPerDay < totalPerHour)
            throw new IllegalArgumentException("INVALID_OPENING_SMS_LIMITS");
    }
}
