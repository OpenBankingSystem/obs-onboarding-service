package ua.obs.onboarding;
import io.grpc.*;
import java.security.cert.X509Certificate;
import java.util.HashSet;
import java.util.Set;
import javax.net.ssl.SSLSession;
import org.springframework.core.annotation.Order;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;
@Component
@GlobalServerInterceptor
@Order(-100)
final class WorkloadAuthorizationInterceptor implements ServerInterceptor {
    static final Context.Key<String> CALLER = Context.key("verified-onboarding-workload");
    private final OnboardingProperties properties;
    WorkloadAuthorizationInterceptor(OnboardingProperties properties) { this.properties = properties; }
    @Override public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
            Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        String caller = peerIdentity(call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION));
        if (caller == null) {
            var failure = Errors.failure(Status.UNAUTHENTICATED, "WORKLOAD_REQUIRED");
            call.close(failure.getStatus(), failure.getTrailers());
            return new ServerCall.Listener<>() {};
        }
        String method = call.getMethodDescriptor().getFullMethodName();
        if (!properties.administrators().contains(caller) || !Set.of(
                "obs.onboarding.v1.OnboardingService/BeginOnboarding", "obs.onboarding.v1.OnboardingService/ResumeOnboarding",
                "obs.onboarding.v1.OnboardingService/GetOnboarding",
                "obs.onboarding.v1.OnboardingService/DeliverActivation",
                "obs.onboarding.v1.OnboardingService/BeginCompanyMigration",
                "obs.onboarding.v1.OnboardingService/GetCompanyMigration").contains(method)) {
            var failure = Errors.failure(Status.PERMISSION_DENIED, "WORKLOAD_ACCESS_DENIED");
            call.close(failure.getStatus(), failure.getTrailers());
            return new ServerCall.Listener<>() {};
        }
        return Contexts.interceptCall(Context.current().withValue(CALLER, caller), call, headers, next);
    }
    private static String peerIdentity(SSLSession session) {
        if (session == null) return null;
        try {
            var chain = session.getPeerCertificates();
            if (chain.length == 0 || !(chain[0] instanceof X509Certificate certificate)) return null;
            certificate.checkValidity();
            var sans = certificate.getSubjectAlternativeNames();
            if (sans == null) return null;
            var identities = new HashSet<String>();
            for (var san : sans) {
                if (san.size() == 2 && Integer.valueOf(6).equals(san.getFirst())
                        && san.get(1) instanceof String uri && uri.startsWith("spiffe://") && uri.length() <= 512) identities.add(uri);
            }
            return identities.size() == 1 ? identities.iterator().next() : null;
        } catch (Exception ex) { return null; }
    }
}
