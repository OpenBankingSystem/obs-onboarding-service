package ua.obs.onboarding.opening;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import ua.obs.onboarding.audit.AuditContext;
import ua.obs.onboarding.audit.AuditTrail;

/** Records refused mutation requests, including JSON/size failures before the use case runs. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
class OpeningHttpAuditFilter extends OncePerRequestFilter {
    private static final String BASE = "/api/public/v1/account-opening";
    private static final Map<String, String> ACTIONS = Map.ofEntries(
            Map.entry("POST /sessions", "OPENING_SESSION_START_REQUEST"),
            Map.entry("POST /sessions/verify", "OPENING_PHONE_VERIFY_REQUEST"),
            Map.entry("PUT /application/selection", "OPENING_SELECTION_REQUEST"),
            Map.entry("PUT /application/questionnaire", "OPENING_QUESTIONNAIRE_REQUEST"),
            Map.entry("POST /application/documents", "OPENING_UPLOAD_REQUEST"),
            Map.entry("POST /application/identity", "OPENING_IDENTITY_REQUEST"),
            Map.entry("POST /application/identity/poll", "OPENING_IDENTITY_POLL_REQUEST"),
            Map.entry("POST /application/documents/generate", "OPENING_DOCUMENTS_REQUEST"),
            Map.entry("POST /application/signing", "OPENING_SIGNING_REQUEST"),
            Map.entry("POST /application/signing/poll", "OPENING_SIGNING_POLL_REQUEST"),
            Map.entry("POST /application/submit", "OPENING_SUBMIT_REQUEST"),
            Map.entry("POST /application/status", "OPENING_PROGRESS_REQUEST"));
    private final AuditTrail audit;
    OpeningHttpAuditFilter(AuditTrail audit) { this.audit = audit; }

    @Override protected boolean shouldNotFilter(HttpServletRequest request) { return action(request) == null; }

    @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
            FilterChain chain) throws ServletException, IOException {
        boolean exception = false;
        try { chain.doFilter(request, response); }
        catch (ServletException | IOException | RuntimeException failed) { exception = true; throw failed; }
        finally {
            int status = exception ? 500 : response.getStatus();
            if (status >= 400) audit.failure(AuditContext.anonymous("WEB"), action(request), "UPDATE",
                    null, null, reason(status), status == 401 || status == 403 || status == 429);
        }
    }

    private static String action(HttpServletRequest request) {
        String path = request.getRequestURI();
        if (request.getMethod().equals("DELETE")
                && path.matches(BASE + "/application/documents/[0-9a-f-]{36}"))
            return "OPENING_DOCUMENT_REMOVE_REQUEST";
        return path.startsWith(BASE + "/") ? ACTIONS.get(request.getMethod() + " " + path.substring(BASE.length())) : null;
    }
    private static String reason(int status) {
        return switch (status) {
            case 400 -> "HTTP_REQUEST_INVALID";
            case 401 -> "APPLICANT_SESSION_REQUIRED";
            case 403 -> "APPLICANT_ACCESS_DENIED";
            case 409 -> "OPENING_REQUEST_CONFLICT";
            case 413 -> "OPENING_REQUEST_TOO_LARGE";
            case 429 -> "OPENING_RATE_LIMITED";
            case 502, 503, 504 -> "BANK_DEPENDENCY_UNAVAILABLE";
            default -> status >= 500 ? "OPENING_REQUEST_FAILED" : "OPENING_REQUEST_REJECTED";
        };
    }
}
