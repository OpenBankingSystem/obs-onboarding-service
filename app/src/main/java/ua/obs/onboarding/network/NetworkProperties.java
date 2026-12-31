package ua.obs.onboarding.network;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Direct peers whose X-Forwarded-For is believed. Empty trusts nobody and uses the socket address. */
@ConfigurationProperties("onboarding.network")
public record NetworkProperties(List<String> trustedProxyCidrs) {
    public NetworkProperties {
        trustedProxyCidrs = trustedProxyCidrs == null ? List.of() : List.copyOf(trustedProxyCidrs);
    }
}
