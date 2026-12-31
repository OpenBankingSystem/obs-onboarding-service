package ua.obs.onboarding.opening;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import ua.obs.onboarding.network.ClientIpResolver;
import ua.obs.onboarding.network.NetworkProperties;
import ua.obs.tls.DeploymentProfile;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({OpeningProperties.class, OpeningSmsLimits.class, NetworkProperties.class})
class OpeningConfiguration {
    @Bean ClientIpResolver clientIpResolver(NetworkProperties network, OpeningProperties opening, Environment environment) {
        // Behind the gateway every applicant would otherwise have its address, and a few codes would stop all of them.
        if (opening.enabled() && network.trustedProxyCidrs().isEmpty() && DeploymentProfile.strict(environment))
            throw new IllegalStateException("Account opening requires ONBOARDING_TRUSTED_PROXY_CIDRS with the address of the gateway");
        return new ClientIpResolver(network);
    }
}
