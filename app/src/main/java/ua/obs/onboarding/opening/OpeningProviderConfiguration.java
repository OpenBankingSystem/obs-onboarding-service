package ua.obs.onboarding.opening;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OpeningProviderSettings.class)
class OpeningProviderConfiguration {
    @Bean
    @ConditionalOnProperty(prefix = "onboarding.opening.provider", name = "enabled", havingValue = "true")
    OpeningProvider httpOpeningProvider(OpeningProviderSettings settings, SslBundles bundles) {
        return new HttpOpeningProvider(settings, bundles);
    }
}
