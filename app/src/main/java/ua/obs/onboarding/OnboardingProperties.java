package ua.obs.onboarding;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
@ConfigurationProperties("onboarding")
public record OnboardingProperties(Set<String> administrators, String receiptKey) {
    public OnboardingProperties { administrators = administrators == null ? Set.of() : Set.copyOf(administrators); }
    @Override public String toString() { return "OnboardingProperties[REDACTED]"; }
}
