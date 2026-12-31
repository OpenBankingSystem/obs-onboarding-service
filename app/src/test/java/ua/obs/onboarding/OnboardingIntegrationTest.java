package ua.obs.onboarding;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.grpc.server.lifecycle.GrpcServerLifecycle;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import ua.obs.access.api.v1.MembershipPolicy;
import ua.obs.onboarding.api.v1.*;
import ua.obs.onboarding.opening.OpeningProvider;
import ua.obs.userprofile.api.v1.PersonalData;

@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.NONE)
class OnboardingIntegrationTest {
    static final String CALLER="spiffe://obs.test/customer-provisioning",OTHER="spiffe://obs.test/auth";
    static final String COMPANY="01900000-0000-7000-8000-000000000011";
    static final PostgreSQLContainer postgres=new PostgreSQLContainer("postgres:18-alpine");
    static final TlsTestMaterial tls;
    static final FakeDependencies dependencies;
    static {
        try { tls=new TlsTestMaterial();dependencies=new FakeDependencies(tls);postgres.start(); }
        catch (Exception ex) { throw new ExceptionInInitializerError(ex); }
    }
    @DynamicPropertySource static void properties(DynamicPropertyRegistry p) {
        p.add("spring.datasource.url",postgres::getJdbcUrl);p.add("spring.datasource.username",postgres::getUsername);p.add("spring.datasource.password",postgres::getPassword);
        p.add("spring.grpc.server.port",() -> 0);
        for (String bundle:List.of("onboarding-server","onboarding-client")) {
            p.add("spring.ssl.bundle.pem."+bundle+".keystore.certificate",() -> tls.authorized.certificate().toString());
            p.add("spring.ssl.bundle.pem."+bundle+".keystore.private-key",() -> tls.authorized.key().toString());
            p.add("spring.ssl.bundle.pem."+bundle+".truststore.certificate",() -> tls.caCertificate.toString());
        }
        for (String service:List.of("auth","profile","corporate","access")) p.add("spring.grpc.client.channels."+service+".address",() -> "localhost:"+dependencies.server.getPort());
        p.add("onboarding.administrators",() -> CALLER+","+OTHER);
        p.add("onboarding.receipt-key",() -> Base64.getEncoder().encodeToString(new byte[32]));
        p.add("onboarding.outbox.enabled",() -> false);
        p.add("obs.messaging.enabled",() -> false);
        p.add("onboarding.events.consumer-enabled",() -> false);
    }
    @org.springframework.test.context.bean.override.mockito.MockitoBean OpeningProvider messages;
    @Autowired GrpcServerLifecycle server;
    @Autowired JdbcTemplate jdbc;
    @Autowired WorkflowStore store;
    @Autowired OnboardingWorkflow workflow;
    @Autowired DependencyGateway gateway;
    @Autowired ReceiptCodec receipts;
    @Autowired UuidV7Generator ids;
    @Autowired Clock clock;
    ManagedChannel channel;
    @BeforeEach void reset() throws Exception {
        jdbc.execute("TRUNCATE onboarding.workflows,onboarding.audit_events,onboarding.outbox_events,onboarding.processed_events,onboarding.event_projection,onboarding.migration_batches,onboarding.migration_employee_reservations,onboarding.messaging_inbox,onboarding.messaging_outbox");
        dependencies.reset();channel=channel(tls.authorized);
    }
    @AfterEach void closeChannel() throws Exception { close(channel); }
    @AfterAll static void cleanup() throws Exception {
        dependencies.server.shutdownNow().awaitTermination(5,TimeUnit.SECONDS);postgres.stop();
        try(var paths=java.nio.file.Files.walk(tls.directory)) { for(var path:paths.sorted(java.util.Comparator.reverseOrder()).toList())java.nio.file.Files.deleteIfExists(path); }
    }
    @Test void completesAndReplaysPersistedWorkflowWithEncryptedActivationReceipt() {
        var response=client(channel).beginOnboarding(request("once"));
        assertThat(response.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_COMPLETED);
        assertThat(response.getLastCompletedStep()).isEqualTo(OnboardingStep.ONBOARDING_STEP_ACTIVATION_ISSUED);
        assertThat(response.getUserId()).isEqualTo(FakeDependencies.USER);assertThat(response.getProfileId()).isEqualTo(FakeDependencies.PROFILE);
        assertThat(response.getLegalEntityId()).isEqualTo(COMPANY);assertThat(response.getActivationSecret()).isEqualTo(FakeDependencies.SECRET);
        assertThat(client(channel).beginOnboarding(request("once"))).isEqualTo(response);
        assertThat(client(channel).getOnboarding(GetOnboardingRequest.newBuilder().setOnboardingId(response.getOnboardingId()).build())).isEqualTo(response);
        var restarted=new OnboardingWorkflow(store,gateway,receipts,ids,clock);
        assertThat(restarted.resume(CALLER,response.getOnboardingId())).isEqualTo(response);
        assertThat(dependencies.identityCalls.get()).isEqualTo(1);assertThat(dependencies.profileCalls.get()).isEqualTo(1);
        assertThat(dependencies.membershipCalls.get()).isEqualTo(1);assertThat(dependencies.activationCalls.get()).isEqualTo(1);
        byte[] encrypted=jdbc.queryForObject("SELECT encrypted_receipt FROM onboarding.workflows",byte[].class);
        assertThat(new String(encrypted,java.nio.charset.StandardCharsets.UTF_8)).doesNotContain(FakeDependencies.SECRET);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM onboarding.audit_events WHERE operation='STEP_COMPLETED'",Long.class)).isEqualTo(5);
        var events=jdbc.queryForList("SELECT payload FROM onboarding.outbox_events ORDER BY event_sequence",String.class)
                .stream().map(OnboardingEventCodec::decode).toList();
        assertThat(events).extracting(OnboardingEvent::getEventSequence).containsExactly(1L,2L,3L,4L,5L,6L,7L);
        assertThat(events).extracting(OnboardingEvent::getEventType).containsExactly(
                OnboardingEventType.ONBOARDING_EVENT_TYPE_CREATED,OnboardingEventType.ONBOARDING_EVENT_TYPE_RUNNING,
                OnboardingEventType.ONBOARDING_EVENT_TYPE_STEP_COMPLETED,OnboardingEventType.ONBOARDING_EVENT_TYPE_STEP_COMPLETED,
                OnboardingEventType.ONBOARDING_EVENT_TYPE_STEP_COMPLETED,OnboardingEventType.ONBOARDING_EVENT_TYPE_STEP_COMPLETED,
                OnboardingEventType.ONBOARDING_EVENT_TYPE_COMPLETED);
        assertThat(events.getLast().getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_COMPLETED);
        assertThat(events.getLast().getUserId()).isEqualTo(response.getUserId());
        assertThat(events.getLast().getProfileId()).isEqualTo(response.getProfileId());
        assertThat(events).extracting(OnboardingEvent::getEventId).doesNotHaveDuplicates();
        for (String payload:jdbc.queryForList("SELECT payload FROM onboarding.outbox_events",String.class)) {
            assertThat(payload).doesNotContain(FakeDependencies.SECRET,"bank.user","BANK_CUSTOMERS","opaque-subject-1",
                    "Юлія","Коваленко","user@example.test",CALLER,"activationSecret","personal","loginIdentifier","sourceSubjectId");
        }
        assertThat(jdbc.queryForObject("SELECT event_sequence FROM onboarding.workflows",Long.class)).isEqualTo(7);
    }
    @Test void activationGoesOnlyToThePhoneOfTheApprovedSnapshot() {
        when(messages.deliverActivation(any(),any())).thenAnswer(call -> new OpeningProvider.InvitationReceipt(
                call.<OpeningProvider.ActivationInvitation>getArgument(1).onboardingId(),true));
        var withPhone=request("invite").toBuilder();withPhone.getPersonalBuilder().setPhoneNum("+380501234567");
        var workflow=client(channel).beginOnboarding(withPhone.build());
        var delivery=DeliverActivationRequest.newBuilder().setIdempotencyKey("send-1").setOnboardingId(workflow.getOnboardingId()).build();
        var response=client(channel).deliverActivation(delivery);
        assertThat(response.getMaskedPhone()).endsWith("4567").doesNotContain("38050");
        client(channel).deliverActivation(delivery);
        client(channel).deliverActivation(delivery.toBuilder().setIdempotencyKey("send-2").build());
        var keys=org.mockito.ArgumentCaptor.forClass(String.class);
        var sent=org.mockito.ArgumentCaptor.forClass(OpeningProvider.ActivationInvitation.class);
        verify(messages,times(3)).deliverActivation(keys.capture(),sent.capture());
        assertThat(sent.getAllValues()).allSatisfy(invitation -> {
            assertThat(invitation.phone()).isEqualTo("+380501234567");
            assertThat(invitation.activationSecret()).isEqualTo(FakeDependencies.SECRET);
            assertThat(invitation.toString()).doesNotContain(FakeDependencies.SECRET,"1234567");
        });
        assertThat(keys.getAllValues().get(0)).isEqualTo(keys.getAllValues().get(1)).isNotEqualTo(keys.getAllValues().get(2));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM onboarding.audit_events WHERE operation='ACTIVATION_DELIVERED'",Long.class)).isEqualTo(3);

        failure(() -> client(channel).deliverActivation(delivery.toBuilder().setIdempotencyKey("").build()),Status.Code.INVALID_ARGUMENT);
        doThrow(new ua.obs.onboarding.opening.OpeningException(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE,"OPENING_PROVIDER_UNAVAILABLE"))
                .when(messages).deliverActivation(any(),any());
        failure(() -> client(channel).deliverActivation(delivery),Status.Code.UNAVAILABLE);
        jdbc.update("UPDATE onboarding.workflows SET activation_expires_at=now()-interval '1 second'");
        failure(() -> client(channel).deliverActivation(delivery),Status.Code.FAILED_PRECONDITION);
    }
    @Test void activationIsNotDeliveredWithoutAPhoneOrBeforeCompletion() {
        var workflow=client(channel).beginOnboarding(request("no-phone"));
        failure(() -> client(channel).deliverActivation(DeliverActivationRequest.newBuilder().setIdempotencyKey("send").setOnboardingId(workflow.getOnboardingId()).build()),Status.Code.FAILED_PRECONDITION);
        dependencies.failCompany=true;
        var pending=client(channel).beginOnboarding(request("not-completed").toBuilder().setSourceSubjectId("opaque-subject-2").setLoginIdentifier("second.user").build());
        failure(() -> client(channel).deliverActivation(DeliverActivationRequest.newBuilder().setIdempotencyKey("send").setOnboardingId(pending.getOnboardingId()).build()),Status.Code.FAILED_PRECONDITION);
        verifyNoInteractions(messages);
    }
    @Test void resumesAfterLostRemoteReplyWithoutRepeatingSideEffect() {
        dependencies.failProfileAfterCommit.set(1);
        var failed=client(channel).beginOnboarding(request("lost-reply"));
        assertThat(failed.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_RETRYABLE_FAILURE);
        assertThat(failed.getLastCompletedStep()).isEqualTo(OnboardingStep.ONBOARDING_STEP_IDENTITY_PROVISIONED);
        assertThat(failed.getFailureReason()).isEqualTo("PROFILE_UNAVAILABLE");assertThat(failed.getActivationSecret()).isEmpty();
        var completed=client(channel).resumeOnboarding(ResumeOnboardingRequest.newBuilder().setOnboardingId(failed.getOnboardingId()).build());
        assertThat(completed.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_COMPLETED);
        assertThat(dependencies.profileCalls.get()).isEqualTo(2);assertThat(dependencies.profiles).hasSize(1);assertThat(dependencies.profileRequests).hasSize(1);
        assertThat(dependencies.profileRequests.keySet()).containsExactly("onboarding:"+failed.getOnboardingId()+":profile");
        assertThat(dependencies.identityCalls.get()).isEqualTo(1);
    }
    @Test void temporaryCompanyOutageStopsBeforeMembershipAndActivationAndThenResumes() {
        dependencies.failCompany=true;
        var failed=client(channel).beginOnboarding(request("company-outage"));
        assertThat(failed.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_RETRYABLE_FAILURE);
        assertThat(failed.getLastCompletedStep()).isEqualTo(OnboardingStep.ONBOARDING_STEP_UNSPECIFIED);
        assertThat(failed.getUserId()).isEmpty();assertThat(dependencies.identityCalls.get()).isZero();
        assertThat(dependencies.membershipCalls.get()).isZero();assertThat(dependencies.activationCalls.get()).isZero();
        dependencies.failCompany=false;
        var resumed=client(channel).beginOnboarding(request("company-outage"));
        assertThat(resumed.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_COMPLETED);
        assertThat(dependencies.identityCalls.get()).isEqualTo(1);assertThat(dependencies.profileCalls.get()).isEqualTo(1);assertThat(dependencies.companyCalls.get()).isEqualTo(3);
    }
    @Test void onlyOneWorkerCanRunAndNetworkCallsHoldNoDatabaseTransaction() throws Exception {
        dependencies.profileEntered=new CountDownLatch(1);dependencies.releaseProfile=new CountDownLatch(1);
        try(var executor=Executors.newSingleThreadExecutor()) {
            var pending=executor.submit(() -> client(channel).beginOnboarding(request("concurrent")));
            try {
                assertThat(dependencies.profileEntered.await(5,TimeUnit.SECONDS)).isTrue();
                assertThat(jdbc.queryForObject("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND state='idle in transaction'",Long.class)).isZero();
                var second=client(channel).beginOnboarding(request("concurrent"));
                assertThat(second.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_RUNNING);
                assertThat(dependencies.profileCalls.get()).isEqualTo(1);
            } finally { dependencies.releaseProfile.countDown(); }
            assertThat(pending.get(10,TimeUnit.SECONDS).getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_COMPLETED);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM onboarding.workflows",Long.class)).isEqualTo(1);
        }
    }
    @Test void expiredLeaseCanBeRecoveredAndOldWorkerIsFencedOut() {
        dependencies.failProfileAfterCommit.set(1);
        var failed=client(channel).beginOnboarding(request("fencing"));
        UUID id=UUID.fromString(failed.getOnboardingId());
        var old=store.claim(CALLER,id,ids.nextId()).orElseThrow();
        jdbc.update("UPDATE onboarding.workflows SET lease_until=clock_timestamp()-interval '1 second' WHERE id=?",id);
        var replacement=store.claim(CALLER,id,ids.nextId()).orElseThrow();
        assertThat(replacement.fence()).isGreaterThan(old.fence());
        assertThat(store.advance(old,2,null,null,null,null)).isEmpty();
        store.failure(old,"STALE_WORKER",false);
        assertThat(store.owned(CALLER,id).leaseOwner()).isEqualTo(replacement.leaseOwner());
        jdbc.update("UPDATE onboarding.workflows SET lease_until=clock_timestamp()-interval '1 second' WHERE id=?",id);
        var restarted=new OnboardingWorkflow(store,gateway,receipts,ids,clock);
        assertThat(restarted.resume(CALLER,id.toString()).getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_COMPLETED);
        assertThat(dependencies.profiles).hasSize(1);
    }
    @Test void foreignOwnerCannotRetrieveOrResumeAndPayloadReuseIsRejected() throws Exception {
        var completed=client(channel).beginOnboarding(request("owner"));
        failure(() -> client(channel).beginOnboarding(request("owner").toBuilder().setPersonal(PersonalData.newBuilder().setFirstName("Іван").setLastName("Коваленко")).build()),Status.Code.FAILED_PRECONDITION);
        var foreign=channel(tls.auth);
        try {
            failure(() -> client(foreign).getOnboarding(GetOnboardingRequest.newBuilder().setOnboardingId(completed.getOnboardingId()).build()),Status.Code.NOT_FOUND);
            failure(() -> client(foreign).resumeOnboarding(ResumeOnboardingRequest.newBuilder().setOnboardingId(completed.getOnboardingId()).build()),Status.Code.NOT_FOUND);
            failure(() -> client(foreign).beginOnboarding(request("other-owner")),Status.Code.ALREADY_EXISTS);
        } finally { close(foreign); }
    }
    @Test void validatesBeforeAnyMutationAndRejectsInactiveCompanyWithoutActivation() {
        failure(() -> client(channel).beginOnboarding(request("bad-name").toBuilder().setPersonal(PersonalData.newBuilder().setFirstName("123").setLastName("Коваленко")).build()),Status.Code.INVALID_ARGUMENT);
        failure(() -> client(channel).beginOnboarding(request("bad-login").toBuilder().setLoginIdentifier("bad@name").build()),Status.Code.INVALID_ARGUMENT);
        failure(() -> client(channel).beginOnboarding(request("bad-role").toBuilder().setMembershipPolicy(MembershipPolicy.newBuilder().addRoles("SUPER_ADMIN")).build()),Status.Code.INVALID_ARGUMENT);
        assertThat(dependencies.identityCalls.get()).isZero();
        dependencies.companyActive=false;
        var rejected=client(channel).beginOnboarding(request("inactive"));
        assertThat(rejected.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_REJECTED);
        assertThat(rejected.getFailureReason()).isEqualTo("COMPANY_NOT_ACTIVE");assertThat(dependencies.activationCalls.get()).isZero();
        assertThat(dependencies.identityCalls.get()).isZero();assertThat(rejected.getUserId()).isEmpty();
        dependencies.companyActive=true;
        assertThat(client(channel).resumeOnboarding(ResumeOnboardingRequest.newBuilder().setOnboardingId(rejected.getOnboardingId()).build()).getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_REJECTED);
    }
    @Test void refusesMismatchedMembershipReplyAndHidesExpiredActivationReceipt() {
        dependencies.foreignMembership=true;
        var failed=client(channel).beginOnboarding(request("echo"));
        assertThat(failed.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_RETRYABLE_FAILURE);
        assertThat(failed.getFailureReason()).isEqualTo("MEMBERSHIP_INVALID_RESPONSE");assertThat(failed.getProfileId()).isEmpty();assertThat(dependencies.activationCalls.get()).isZero();
        dependencies.foreignMembership=false;dependencies.memberships.clear();
        var completed=client(channel).resumeOnboarding(ResumeOnboardingRequest.newBuilder().setOnboardingId(failed.getOnboardingId()).build());
        var futureClock=Clock.fixed(Instant.now().plusSeconds(7200),ZoneOffset.UTC);
        var later=new OnboardingWorkflow(store,gateway,receipts,new UuidV7Generator(futureClock),futureClock).get(CALLER,completed.getOnboardingId());
        assertThat(later.getActivationSecret()).isEmpty();assertThat(later.getFailureReason()).isEqualTo("ACTIVATION_EXPIRED");
    }
    @Test void requiresAuthorizedWorkloadAndMutualTls() throws Exception {
        var denied=channel(tls.denied);
        var noCertificate=NettyChannelBuilder.forAddress("localhost",server.getPort()).sslContext(GrpcSslContexts.forClient().trustManager(tls.caCertificate.toFile()).build()).build();
        try {
            failure(() -> client(denied).beginOnboarding(request("denied")),Status.Code.PERMISSION_DENIED);
            assertThatThrownBy(() -> client(noCertificate).beginOnboarding(request("no-certificate"))).isInstanceOf(StatusRuntimeException.class);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM onboarding.workflows",Long.class)).isZero();
        } finally { close(denied);close(noCertificate); }
    }
    static BeginOnboardingRequest request(String key) {
        return BeginOnboardingRequest.newBuilder().setIdempotencyKey(key).setLegalEntityId(COMPANY).setLoginIdentifier("bank.user")
                .setSourceSystem("BANK_CUSTOMERS").setSourceSubjectId("opaque-subject-1")
                .setPersonal(PersonalData.newBuilder().setFirstName("Юлія").setLastName("Коваленко").setEmail("user@example.test"))
                .setMembershipPolicy(MembershipPolicy.newBuilder().addRoles("OWNER")).build();
    }
    ManagedChannel channel(TlsTestMaterial.Leaf leaf) throws Exception {
        return NettyChannelBuilder.forAddress("localhost",server.getPort()).sslContext(GrpcSslContexts.forClient().trustManager(tls.caCertificate.toFile())
                .keyManager(leaf.certificate().toFile(),leaf.key().toFile()).build()).build();
    }
    static OnboardingServiceGrpc.OnboardingServiceBlockingStub client(ManagedChannel channel) { return OnboardingServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10,TimeUnit.SECONDS); }
    static void close(ManagedChannel channel) throws Exception { channel.shutdownNow().awaitTermination(5,TimeUnit.SECONDS); }
    static void failure(Runnable action,Status.Code code) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(StatusRuntimeException.class,ex -> assertThat(ex.getStatus().getCode()).isEqualTo(code));
    }
}
