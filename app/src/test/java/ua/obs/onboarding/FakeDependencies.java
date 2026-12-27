package ua.obs.onboarding;

import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.netty.handler.ssl.ClientAuth;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import ua.obs.auth.api.v1.*;
import ua.obs.userprofile.api.v1.*;
import ua.obs.access.api.v1.*;
import ua.obs.onboarding.corporatewire.v1.*;

/** Actual mTLS dependency server with controllable failure and reply-loss windows. */
final class FakeDependencies {
    static final String USER="01900000-0000-7000-8000-000000000031";
    static final String PROFILE="01900000-0000-7000-8000-000000000041";
    static final String SECRET=Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[32]);
    final AtomicInteger identityCalls=new AtomicInteger(),profileCalls=new AtomicInteger(),companyCalls=new AtomicInteger(),membershipCalls=new AtomicInteger(),activationCalls=new AtomicInteger();
    final Map<String,ProvisionCustomerIdentityResponse> identities=new ConcurrentHashMap<>();
    final Map<String,CreateUserRequest> profileRequests=new ConcurrentHashMap<>();
    final Map<String,UserProfile> profiles=new ConcurrentHashMap<>();
    final Map<String,AccessMembership> memberships=new ConcurrentHashMap<>();
    final Map<String,IssueActivationGrantResponse> activations=new ConcurrentHashMap<>();
    volatile boolean failCompany,companyActive=true,foreignMembership;
    final AtomicInteger failProfileAfterCommit=new AtomicInteger();
    volatile CountDownLatch profileEntered,releaseProfile;
    final Server server;
    FakeDependencies(TlsTestMaterial tls) throws Exception {
        server=NettyServerBuilder.forPort(0).sslContext(GrpcSslContexts.forServer(tls.authorized.certificate().toFile(),tls.authorized.key().toFile())
                        .trustManager(tls.caCertificate.toFile()).clientAuth(ClientAuth.REQUIRE).build())
                .addService(new CustomerIdentityServiceGrpc.CustomerIdentityServiceImplBase() {
                    @Override public void provisionCustomerIdentity(ProvisionCustomerIdentityRequest request,StreamObserver<ProvisionCustomerIdentityResponse> observer) {
                        identityCalls.incrementAndGet();
                        respond(observer,identities.computeIfAbsent(request.getIdempotencyKey(),key -> ProvisionCustomerIdentityResponse.newBuilder()
                                .setUserId(USER).setStatus(IdentityStatus.IDENTITY_STATUS_PENDING_ACTIVATION).build()));
                    }
                    @Override public void issueActivationGrant(IssueActivationGrantRequest request,StreamObserver<IssueActivationGrantResponse> observer) {
                        activationCalls.incrementAndGet();
                        respond(observer,activations.computeIfAbsent(request.getIdempotencyKey(),key -> IssueActivationGrantResponse.newBuilder()
                                .setActivationSecret(SECRET).setExpiresAt(InputValidation.timestamp(Instant.now().plusSeconds(3600))).build()));
                    }
                })
                .addService(new UserProfileServiceGrpc.UserProfileServiceImplBase() {
                    @Override public void createUser(CreateUserRequest request,StreamObserver<UserProfile> observer) {
                        profileCalls.incrementAndGet();
                        profileRequests.putIfAbsent(request.getIdempotencyKey(),request);
                        var response=profiles.computeIfAbsent(request.getIdempotencyKey(),key -> UserProfile.newBuilder().setUserId(request.getUserId())
                                .setPersonal(request.getPersonal()).setVersion(1).build());
                        var entered=profileEntered;var release=releaseProfile;
                        if (entered!=null && release!=null) {
                            entered.countDown();
                            try { release.await(1,TimeUnit.SECONDS); } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
                        }
                        if (failProfileAfterCommit.getAndUpdate(value -> Math.max(0,value-1))>0) observer.onError(Status.UNAVAILABLE.asRuntimeException());
                        else respond(observer,response);
                    }
                })
                .addService(new CorporateClientServiceGrpc.CorporateClientServiceImplBase() {
                    @Override public void readClient(ReadClientRequest request,StreamObserver<CorporateClient> observer) {
                        companyCalls.incrementAndGet();
                        if (failCompany) observer.onError(Status.UNAVAILABLE.asRuntimeException());
                        else respond(observer,CorporateClient.newBuilder().setClientId(request.getClientId()).setRevision(1)
                                .setDetails(ClientDetails.newBuilder().setLegalName("Компанія"))
                                .setState(companyActive?ClientState.CLIENT_STATE_ACTIVE:ClientState.CLIENT_STATE_SUSPENDED).build());
                    }
                })
                .addService(new AccessAdministrationServiceGrpc.AccessAdministrationServiceImplBase() {
                    @Override public void grantMembership(GrantMembershipRequest request,StreamObserver<AccessMembership> observer) {
                        membershipCalls.incrementAndGet();
                        respond(observer,memberships.computeIfAbsent(request.getIdempotencyKey(),key -> AccessMembership.newBuilder()
                                .setUserId(foreignMembership?"01900000-0000-7000-8000-000000000099":request.getUserId())
                                .setProfileId(PROFILE).setLegalEntityId(request.getLegalEntityId()).setPolicy(request.getPolicy())
                                .setStatus(MembershipStatus.MEMBERSHIP_STATUS_ACTIVE).setRevision(1).build()));
                    }
                }).build().start();
    }
    void reset() {
        identityCalls.set(0);profileCalls.set(0);companyCalls.set(0);membershipCalls.set(0);activationCalls.set(0);
        identities.clear();profiles.clear();profileRequests.clear();memberships.clear();activations.clear();
        failCompany=false;companyActive=true;foreignMembership=false;failProfileAfterCommit.set(0);profileEntered=null;releaseProfile=null;
    }
    static <T> void respond(StreamObserver<T> observer,T value) { observer.onNext(value);observer.onCompleted(); }
}
