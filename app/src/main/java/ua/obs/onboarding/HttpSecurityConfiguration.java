package ua.obs.onboarding;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
@Configuration(proxyBeanMethods = false)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
class HttpSecurityConfiguration {
    @Bean SecurityFilterChain healthOnly(HttpSecurity http) throws Exception {
        return http.csrf(c -> c.disable()).sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .httpBasic(c -> c.disable()).formLogin(c -> c.disable()).logout(c -> c.disable())
                .authorizeHttpRequests(r -> r.requestMatchers("/actuator/health", "/actuator/health/liveness", "/actuator/health/readiness")
                        .permitAll()
                        // Applicant bearer sessions are checked by the account-opening boundary.
                        // These sessions never grant access to the trusted migration API.
                        .requestMatchers("/api/public/v1/account-opening", "/api/public/v1/account-opening/**")
                        .permitAll().anyRequest().denyAll()).build();
    }
}
