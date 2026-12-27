package ua.obs.onboarding.opening;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class OpeningBodyLimitFilterTest {
    @Test void rejectsOversizedFormBeforeApplicationCodeAndDoesNotExposePayload() throws Exception {
        MockHttpServletRequest request = request("/application/questionnaire", new byte[300_000]);
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicBoolean called = new AtomicBoolean();
        new OpeningBodyLimitFilter().doFilter(request, response, (incoming, outgoing) -> called.set(true));
        assertThat(response.getStatus()).isEqualTo(413);
        assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
        assertThat(called).isFalse();
    }

    @Test void boundsUndeclaredChunkedBodyAndPreservesNormalJson() throws Exception {
        MockHttpServletRequest oversized = new MockHttpServletRequest("POST", "/api/public/v1/account-opening/sessions") {
            @Override public long getContentLengthLong() { return -1; }
        };
        oversized.setContent(new byte[300_000]);
        MockHttpServletResponse rejected = new MockHttpServletResponse();
        new OpeningBodyLimitFilter().doFilter(oversized, rejected, (incoming, outgoing) -> { throw new AssertionError("called"); });
        assertThat(rejected.getStatus()).isEqualTo(413);
        byte[] json = "{\"revision\":1}".getBytes(StandardCharsets.UTF_8);
        MockHttpServletRequest normal = request("/application/submit", json);
        AtomicBoolean called = new AtomicBoolean();
        new OpeningBodyLimitFilter().doFilter(normal, new MockHttpServletResponse(), (incoming, outgoing) -> {
            assertThat(incoming.getInputStream().readAllBytes()).isEqualTo(json);
            called.set(true);
        });
        assertThat(called).isTrue();
    }

    private static MockHttpServletRequest request(String path, byte[] body) {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/public/v1/account-opening" + path);
        request.setContentType("application/json");
        request.setContent(body);
        return request;
    }
}
