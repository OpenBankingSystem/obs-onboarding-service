package ua.obs.onboarding.opening;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import ua.obs.onboarding.network.ClientIpResolver;
import ua.obs.onboarding.network.NetworkProperties;

class OpeningSenderAddressTest {
    private static final String KEY = "0123456789abcdef";
    private final OpeningService service = mock(OpeningService.class);

    @Test void takesTheAddressFromTheGatewayAndNotFromTheApplicant() throws Exception {
        start(List.of("127.0.0.1/32"), "203.0.113.1, 198.51.100.7", 200);
        verify(service).start(any(), eq(KEY), eq("198.51.100.7"));
    }

    @Test void believesNobodyElse() throws Exception {
        start(List.of("10.0.0.0/8"), "198.51.100.7", 200);
        verify(service).start(any(), eq(KEY), eq("127.0.0.1"));
    }

    @Test void sendsNothingWhenTheGatewayNamesNoUsableAddress() throws Exception {
        start(List.of("127.0.0.1/32"), "unknown", 400);
        verifyNoInteractions(service);
    }

    @Test void deploymentMustNameItsGateway() {
        var enabled = new OpeningProperties(true, null, null, null, 0, 0, null, null);
        var disabled = new OpeningProperties(false, null, null, null, 0, 0, null, null);
        var nobody = new NetworkProperties(List.of());
        var configuration = new OpeningConfiguration();
        assertThatThrownBy(() -> configuration.clientIpResolver(nobody, enabled, new MockEnvironment()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("ONBOARDING_TRUSTED_PROXY_CIDRS");
        assertThat(configuration.clientIpResolver(new NetworkProperties(List.of("10.0.0.5")), enabled, new MockEnvironment())).isNotNull();
        assertThat(configuration.clientIpResolver(nobody, disabled, new MockEnvironment())).isNotNull();
        var development = new MockEnvironment();
        development.setActiveProfiles("dev");
        assertThat(configuration.clientIpResolver(nobody, enabled, development)).isNotNull();
    }

    private void start(List<String> trusted, String forwarded, int expected) throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new OpeningController(service, new ClientIpResolver(new NetworkProperties(trusted))))
                .setControllerAdvice(new OpeningErrorHandler()).build();
        mvc.perform(post("/api/public/v1/account-opening/sessions").header("X-Forwarded-For", forwarded).header("Idempotency-Key", KEY)
                .contentType("application/json").content("{\"phone\":\"+380671234567\",\"edrpou\":\"12345678\"}")).andExpect(status().is(expected));
    }
}
