package ua.obs.onboarding.audit;
import io.grpc.*;
import java.security.cert.X509Certificate;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.core.annotation.Order;
import org.springframework.grpc.server.GlobalServerInterceptor;
import org.springframework.stereotype.Component;
/** Wraps the authorization guard as well as DTO parsing; ordinary reads are excluded. */
@Component @GlobalServerInterceptor @Order(-200)
public class AuditRpcBoundary implements ServerInterceptor {
    private final AuditTrail audit;
    public AuditRpcBoundary(AuditTrail audit) { this.audit = audit; }
    private record Descriptor(String action,String operation,String resource) { }
    @Override public <Q,A> ServerCall.Listener<Q> interceptCall(ServerCall<Q,A> call,Metadata headers,ServerCallHandler<Q,A> next) {
        Descriptor descriptor = METHODS.get(call.getMethodDescriptor().getFullMethodName());
        if (descriptor == null) return next.startCall(call,headers);
        String peer = identity(call); AuditContext context = peer == null ? AuditContext.anonymous("API") : AuditContext.workload(peer);
        AtomicBoolean recorded = new AtomicBoolean();
        var wrapped = new ForwardingServerCall.SimpleForwardingServerCall<Q,A>(call) {
            @Override public void close(Status status,Metadata trailers) {
                // A cancelled/ambiguous transport response is not proof that the owner rolled back.
                if (!status.isOk() && status.getCode() != Status.Code.CANCELLED && status.getCode() != Status.Code.DEADLINE_EXCEEDED
                        && status.getCode() != Status.Code.UNKNOWN && recorded.compareAndSet(false,true)) {
                    boolean denied = switch (status.getCode()) { case UNAUTHENTICATED,PERMISSION_DENIED,INVALID_ARGUMENT,ALREADY_EXISTS,NOT_FOUND,FAILED_PRECONDITION,OUT_OF_RANGE -> true; default -> false; };
                    audit.failure(context,descriptor.action(),descriptor.operation(),descriptor.resource(),null,reason(status,trailers),denied);
                }
                super.close(status,trailers);
            }
        };
        return Contexts.interceptCall(Context.current().withValue(AuditFailureState.RPC_RECORDED,recorded),wrapped,headers,next);
    }
    private static String reason(Status status,Metadata trailers) {
        var details = io.grpc.protobuf.StatusProto.fromStatusAndTrailers(status,trailers);
        if (details != null) for (var detail : details.getDetailsList()) {
            try {
                if (detail.is(com.google.rpc.ErrorInfo.class)) {
                    String code = detail.unpack(com.google.rpc.ErrorInfo.class).getReason();
                    if (code.matches("[A-Z][A-Z0-9_]{1,63}")) return code;
                }
            } catch (com.google.protobuf.InvalidProtocolBufferException ignored) { }
        }
        return "GRPC_" + status.getCode().name();
    }
    private static String identity(ServerCall<?,?> call) {
        try {
            var session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            if (session == null || !(session.getPeerCertificates()[0] instanceof X509Certificate certificate)) return null;
            certificate.checkValidity(); var alternatives = certificate.getSubjectAlternativeNames(); if (alternatives == null) return null;
            var identities = new HashSet<String>();
            for (var alternative : alternatives) if (alternative.size() >= 2 && Integer.valueOf(6).equals(alternative.getFirst())
                    && alternative.get(1) instanceof String value && value.startsWith("spiffe://")) identities.add(value);
            if (identities.size() != 1) return null;
            String value = identities.iterator().next(); var uri = java.net.URI.create(value);
            return value.length() <= 200 && uri.getHost() != null && uri.getPort() == -1 && uri.getUserInfo() == null && uri.getQuery() == null
                    && uri.getFragment() == null && uri.getPath() != null && !uri.getPath().isBlank() ? value : null;
        } catch (Exception rejected) { return null; }
    }
    private static final Map<String,Descriptor> METHODS = Map.ofEntries(
        Map.entry("obs.onboarding.v1.OnboardingService/BeginOnboarding",new Descriptor("ONBOARDING_CREATED","CREATE","ONBOARDING")),
        Map.entry("obs.onboarding.v1.OnboardingService/ResumeOnboarding",new Descriptor("ONBOARDING_RESUMED","UPDATE","ONBOARDING")),
        Map.entry("obs.onboarding.v1.OnboardingService/DeliverActivation",new Descriptor("ACTIVATION_DELIVERED","CREATE","ONBOARDING")),
        Map.entry("obs.onboarding.v1.OnboardingService/BeginCompanyMigration",new Descriptor("COMPANY_MIGRATION_CREATED","CREATE","COMPANY_MIGRATION")));
}
