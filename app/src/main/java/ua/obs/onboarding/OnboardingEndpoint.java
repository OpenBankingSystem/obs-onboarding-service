package ua.obs.onboarding;
import io.grpc.Status;
import ua.obs.onboarding.audit.AuditContext;
import ua.obs.onboarding.audit.AuditTrail;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.function.Supplier;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import ua.obs.onboarding.api.v1.*;
@Service
final class OnboardingEndpoint extends OnboardingServiceGrpc.OnboardingServiceImplBase {
    private final OnboardingWorkflow workflow;
    private final AuditTrail audit;
    OnboardingEndpoint(OnboardingWorkflow workflow, AuditTrail audit) { this.workflow=workflow; this.audit=audit; }
    @Override public void beginOnboarding(BeginOnboardingRequest request,StreamObserver<Onboarding> observer) {
        executeMutation(observer,"ONBOARDING_CREATED","CREATE","ONBOARDING",null,() -> workflow.begin(WorkloadAuthorizationInterceptor.CALLER.get(),request));
    }
    @Override public void resumeOnboarding(ResumeOnboardingRequest request,StreamObserver<Onboarding> observer) {
        executeMutation(observer,"ONBOARDING_RESUMED","UPDATE","ONBOARDING",safeId(request.getOnboardingId()),() -> workflow.resume(WorkloadAuthorizationInterceptor.CALLER.get(),request.getOnboardingId()));
    }
    @Override public void getOnboarding(GetOnboardingRequest request,StreamObserver<Onboarding> observer) {
        execute(observer,() -> workflow.get(WorkloadAuthorizationInterceptor.CALLER.get(),request.getOnboardingId()));
    }
    @Override public void deliverActivation(DeliverActivationRequest request,StreamObserver<DeliverActivationResponse> observer) {
        executeMutation(observer,"ACTIVATION_DELIVERED","CREATE","ONBOARDING",safeId(request.getOnboardingId()),() -> workflow.deliverActivation(WorkloadAuthorizationInterceptor.CALLER.get(),request));
    }
    @Override public void beginCompanyMigration(BeginCompanyMigrationRequest request,StreamObserver<CompanyMigration> observer) {
        executeMutation(observer,"COMPANY_MIGRATION_CREATED","CREATE","COMPANY_MIGRATION",null,()->workflow.beginBatch(WorkloadAuthorizationInterceptor.CALLER.get(),request));
    }
    @Override public void getCompanyMigration(GetCompanyMigrationRequest request,StreamObserver<CompanyMigration> observer) {
        execute(observer,()->workflow.getBatch(WorkloadAuthorizationInterceptor.CALLER.get(),request.getMigrationId()));
    }
    private <T> void executeMutation(StreamObserver<T> observer,String eventAction,String operation,String resource,String id,Supplier<T> action) {
        String caller = WorkloadAuthorizationInterceptor.CALLER.get();
        AuditContext context = caller == null ? AuditContext.anonymous("API") : AuditContext.workload(caller);
        T result;
        var probe = ua.obs.onboarding.audit.AuditFailureState.openProbe();
        try { result = action.get(); }
        catch (RuntimeException failure) {
            if (failure instanceof org.springframework.transaction.TransactionSystemException || failure instanceof org.springframework.transaction.HeuristicCompletionException) {
                ua.obs.onboarding.audit.AuditFailureState.markRecorded(); observer.onError(Errors.failure(Status.UNAVAILABLE,"WORKFLOW_COMMIT_UNKNOWN")); return;
            }
            String reason = failure instanceof StatusRuntimeException grpc ? safeReason(grpc) : failure instanceof DataAccessException ? "WORKFLOW_STORE_UNAVAILABLE" : "WORKFLOW_FAILURE";
            boolean denied = failure instanceof StatusRuntimeException grpc && grpc.getStatus().getCode() != Status.Code.INTERNAL && grpc.getStatus().getCode() != Status.Code.UNAVAILABLE;
            if (!probe.committed()) audit.failure(context,eventAction,operation,resource,id,reason,denied);
            if (failure instanceof StatusRuntimeException) observer.onError(failure);
            else observer.onError(Errors.failure(failure instanceof DataAccessException ? Status.UNAVAILABLE : Status.INTERNAL,reason));
            return;
        } finally { probe.close(); }
        observer.onNext(result); observer.onCompleted();
    }
    private static String safeId(String value) {
        try { return java.util.UUID.fromString(value).toString(); } catch (IllegalArgumentException failure) { return null; }
    }
    private static String safeReason(StatusRuntimeException failure) {
        var status = io.grpc.protobuf.StatusProto.fromThrowable(failure);
        if (status != null) for (var detail : status.getDetailsList()) {
            try {
                if (detail.is(com.google.rpc.ErrorInfo.class)) {
                    String reason = detail.unpack(com.google.rpc.ErrorInfo.class).getReason();
                    if (reason.matches("[A-Z][A-Z0-9_]{1,63}")) return reason;
                }
            } catch (com.google.protobuf.InvalidProtocolBufferException ignored) { }
        }
        return "ONBOARDING_" + failure.getStatus().getCode().name();
    }
    private static <T> void execute(StreamObserver<T> observer,Supplier<T> action) {
        try { observer.onNext(action.get());observer.onCompleted(); }
        catch (StatusRuntimeException ex) { observer.onError(ex); }
        catch (DataAccessException ex) { observer.onError(Errors.failure(Status.UNAVAILABLE,"WORKFLOW_STORE_UNAVAILABLE")); }
        catch (RuntimeException ex) { observer.onError(Errors.failure(Status.INTERNAL,"WORKFLOW_FAILURE")); }
    }
}
