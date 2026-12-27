package ua.obs.onboarding.opening;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import ua.obs.onboarding.audit.AuditTrail;

class OpeningHttpAuditFilterTest {
    @Test void recordsPreControllerSizeRefusalWithoutRequestData() throws Exception {
        AuditTrail audit = mock(AuditTrail.class);
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/public/v1/account-opening/sessions");
        request.setContent(new byte[300_000]);
        MockHttpServletResponse response = new MockHttpServletResponse();
        new OpeningHttpAuditFilter(audit).doFilter(request, response,
                (incoming, outgoing) -> new OpeningBodyLimitFilter().doFilter(incoming, outgoing,
                        (ignoredRequest, ignoredResponse) -> { throw new AssertionError("controller must not run"); }));
        verify(audit).failure(any(), eq("OPENING_SESSION_START_REQUEST"), eq("UPDATE"), isNull(), isNull(),
                eq("OPENING_REQUEST_TOO_LARGE"), eq(false));
    }

    @Test void doesNotInventMutationAuditForStatusReadsOrSuccessfulRequests() throws Exception {
        AuditTrail audit = mock(AuditTrail.class);
        new OpeningHttpAuditFilter(audit).doFilter(new MockHttpServletRequest("GET", "/api/public/v1/account-opening/application"),
                new MockHttpServletResponse(), (incoming, outgoing) -> ((jakarta.servlet.http.HttpServletResponse) outgoing).setStatus(401));
        new OpeningHttpAuditFilter(audit).doFilter(new MockHttpServletRequest("POST", "/api/public/v1/account-opening/application/submit"),
                new MockHttpServletResponse(), (incoming, outgoing) -> {});
        verifyNoInteractions(audit);
    }
}
