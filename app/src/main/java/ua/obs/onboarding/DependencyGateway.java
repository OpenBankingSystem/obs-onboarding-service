package ua.obs.onboarding;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;
import ua.obs.auth.api.v1.*;
import ua.obs.userprofile.api.v1.*;
import ua.obs.access.api.v1.*;
import ua.obs.onboarding.api.v1.BeginOnboardingRequest;
import ua.obs.onboarding.corporatewire.v1.*;

/** RPC boundaries verify echoed identifiers; errors never carry remote payloads. */
@Component
final class DependencyGateway {
    private final CustomerIdentityServiceGrpc.CustomerIdentityServiceBlockingStub auth;
    private final UserProfileServiceGrpc.UserProfileServiceBlockingStub profiles;
    private final CorporateClientServiceGrpc.CorporateClientServiceBlockingStub corporate;
    private final AccessAdministrationServiceGrpc.AccessAdministrationServiceBlockingStub access;
    private final Clock clock;
    DependencyGateway(CustomerIdentityServiceGrpc.CustomerIdentityServiceBlockingStub auth,
            UserProfileServiceGrpc.UserProfileServiceBlockingStub profiles,
            CorporateClientServiceGrpc.CorporateClientServiceBlockingStub corporate,
            AccessAdministrationServiceGrpc.AccessAdministrationServiceBlockingStub access, Clock clock) {
        this.auth=auth;this.profiles=profiles;this.corporate=corporate;this.access=access;this.clock=clock;
    }
    static final class Failure extends RuntimeException {
        final String reason; final boolean retryable;
        Failure(String reason,boolean retryable) { super(reason);this.reason=reason;this.retryable=retryable; }
    }
    UUID provision(UUID workflow, BeginOnboardingRequest request) {
        var response=call("IDENTITY",() -> auth.withDeadlineAfter(1500,TimeUnit.MILLISECONDS).provisionCustomerIdentity(
                ProvisionCustomerIdentityRequest.newBuilder().setIdempotencyKey(key(workflow,"identity"))
                        .setSourceSystem(request.getSourceSystem()).setSourceSubjectId(request.getSourceSubjectId()).build()));
        if (response.getStatus()!=IdentityStatus.IDENTITY_STATUS_PENDING_ACTIVATION) throw new Failure("IDENTITY_NOT_PENDING",false);
        return echoedUuid("IDENTITY",response.getUserId());
    }
    void createProfile(UUID workflow, UUID user, BeginOnboardingRequest request) {
        var command=CreateUserRequest.newBuilder().setIdempotencyKey(key(workflow,"profile")).setUserId(user.toString())
                .setPersonal(request.getPersonal());
        if (request.hasSettings()) command.setSettings(request.getSettings());
        var response=call("PROFILE",() -> profiles.withDeadlineAfter(1500,TimeUnit.MILLISECONDS).createUser(command.build()));
        if (!response.getUserId().equals(user.toString()) || response.getVersion()<1) throw new Failure("PROFILE_INVALID_RESPONSE",true);
    }
    void requireActiveCompany(UUID company) {
        var response=call("COMPANY",() -> corporate.withDeadlineAfter(1500,TimeUnit.MILLISECONDS).readClient(
                ReadClientRequest.newBuilder().setClientId(company.toString()).build()));
        if (!company.toString().equals(response.getClientId()) || response.getRevision()<1 || !response.hasDetails()
                || response.getDetails().getLegalName().isBlank() || response.getState()==ClientState.UNRECOGNIZED
                || response.getState()==ClientState.CLIENT_STATE_UNSPECIFIED) throw new Failure("COMPANY_INVALID_RESPONSE",true);
        if (response.getState()!=ClientState.CLIENT_STATE_ACTIVE) throw new Failure("COMPANY_NOT_ACTIVE",false);
    }
    UUID grantMembership(UUID workflow, UUID user, UUID company, BeginOnboardingRequest request) {
        var response=call("MEMBERSHIP",() -> access.withDeadlineAfter(1500,TimeUnit.MILLISECONDS).grantMembership(
                GrantMembershipRequest.newBuilder().setIdempotencyKey(key(workflow,"membership")).setUserId(user.toString())
                        .setLegalEntityId(company.toString()).setPolicy(request.getMembershipPolicy()).build()));
        if (!response.getUserId().equals(user.toString()) || !response.getLegalEntityId().equals(company.toString())
                || response.getStatus()!=MembershipStatus.MEMBERSHIP_STATUS_ACTIVE || response.getRevision()<1)
            throw new Failure("MEMBERSHIP_INVALID_RESPONSE",true);
        return echoedUuid("MEMBERSHIP",response.getProfileId());
    }
    IssueActivationGrantResponse issueActivation(UUID workflow, UUID user, BeginOnboardingRequest request) {
        var response=call("ACTIVATION",() -> auth.withDeadlineAfter(1500,TimeUnit.MILLISECONDS).issueActivationGrant(
                IssueActivationGrantRequest.newBuilder().setIdempotencyKey(key(workflow,"activation")).setUserId(user.toString())
                        .setLoginIdentifier(request.getLoginIdentifier()).build()));
        try {
            byte[] secret=Base64.getUrlDecoder().decode(response.getActivationSecret());
            Instant expiry=InputValidation.instant(response.getExpiresAt());
            if (secret.length!=32 || !Base64.getUrlEncoder().withoutPadding().encodeToString(secret).equals(response.getActivationSecret())
                    || !response.hasExpiresAt() || !expiry.isAfter(clock.instant())) throw new IllegalArgumentException();
        } catch (IllegalArgumentException | StatusRuntimeException ex) { throw new Failure("ACTIVATION_INVALID_RESPONSE",true); }
        return response;
    }
    static String key(UUID workflow,String step) { return "onboarding:"+workflow+":"+step; }
    private static UUID echoedUuid(String stage,String value) {
        try { return InputValidation.identifier(value); }
        catch (StatusRuntimeException ex) { throw new Failure(stage+"_INVALID_RESPONSE",true); }
    }
    private static <T> T call(String stage,Supplier<T> operation) {
        try { return operation.get(); }
        catch (StatusRuntimeException ex) {
            var code=ex.getStatus().getCode();
            boolean retryable=switch(code) {
                case INVALID_ARGUMENT,NOT_FOUND,ALREADY_EXISTS,FAILED_PRECONDITION,OUT_OF_RANGE -> false;
                default -> true;
            };
            throw new Failure(stage+"_"+code.name(),retryable);
        }
    }
}
