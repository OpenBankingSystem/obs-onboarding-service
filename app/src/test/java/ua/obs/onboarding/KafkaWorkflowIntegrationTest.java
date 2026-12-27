package ua.obs.onboarding;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.verifyNoInteractions;

import io.grpc.ManagedChannel;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.grpc.server.lifecycle.GrpcServerLifecycle;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import ua.obs.access.api.v1.*;
import ua.obs.auth.api.v1.*;
import ua.obs.messaging.*;
import ua.obs.onboarding.api.v1.*;
import ua.obs.onboarding.corporatewire.v1.*;
import ua.obs.rules.api.v1.*;
import ua.obs.userprofile.api.v1.*;

/** Full production coordinator wiring, real broker/DB and the authenticated public API. */
@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.NONE)
@DirtiesContext(classMode=DirtiesContext.ClassMode.AFTER_CLASS)
class KafkaWorkflowIntegrationTest {
    static final String CALLER="spiffe://obs.test/customer-provisioning";
    static final String COMPANY="01900000-0000-7000-8000-000000000011";
    static final String USER="01900000-0000-7000-8000-000000000012";
    static final String MEMBERSHIP="01900000-0000-7000-8000-000000000013";
    static final String KEY=Base64.getEncoder().encodeToString(new byte[32]);
    static final String SECRET=Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[32]);
    static final List<String> PEERS=List.of("rules","corporate","auth","profile","access");
    static final PostgreSQLContainer postgres=new PostgreSQLContainer("postgres:18-alpine");
    static final KafkaContainer broker=new KafkaContainer("apache/kafka-native:3.8.0");
    static final TlsTestMaterial tls;
    static {
        try {
            tls=new TlsTestMaterial(); postgres.start(); broker.start();
            try(var admin=AdminClient.create(Map.of("bootstrap.servers",broker.getBootstrapServers()))) {
                var topics=new java.util.ArrayList<NewTopic>();
                PEERS.forEach(peer->topics.add(new NewTopic("obs.onboarding.commands."+peer+".v1",3,(short)1)));
                topics.add(new NewTopic("obs.onboarding.replies.v1",3,(short)1));
                topics.add(new NewTopic("obs.onboarding.events.v1",3,(short)1));
                admin.createTopics(topics).all().get(10,TimeUnit.SECONDS);
            }
        } catch(Exception failure) { throw new ExceptionInInitializerError(failure); }
    }
    @DynamicPropertySource static void properties(DynamicPropertyRegistry p) {
        p.add("spring.datasource.url",postgres::getJdbcUrl);p.add("spring.datasource.username",postgres::getUsername);p.add("spring.datasource.password",postgres::getPassword);
        p.add("spring.kafka.bootstrap-servers",broker::getBootstrapServers);
        p.add("spring.threads.virtual.enabled",()->false);
        p.add("spring.grpc.server.port",()->0);
        for(String bundle:List.of("onboarding-server","onboarding-client")) {
            p.add("spring.ssl.bundle.pem."+bundle+".keystore.certificate",()->tls.authorized.certificate().toString());
            p.add("spring.ssl.bundle.pem."+bundle+".keystore.private-key",()->tls.authorized.key().toString());
            p.add("spring.ssl.bundle.pem."+bundle+".truststore.certificate",()->tls.caCertificate.toString());
        }
        p.add("onboarding.administrators",()->CALLER);p.add("onboarding.receipt-key",()->KEY);
        p.add("obs.messaging.enabled",()->true);p.add("obs.messaging.poll-interval",()->"100ms");
        PEERS.forEach(peer->p.add("obs.messaging.keys."+peer,()->KEY));
        p.add("onboarding.outbox.enabled",()->true);p.add("onboarding.outbox.poll-interval",()->"100ms");
        p.add("onboarding.events.consumer-enabled",()->true);
    }
    @Autowired GrpcServerLifecycle server;
    @Autowired @org.springframework.beans.factory.annotation.Qualifier("reliableKafkaTemplate") KafkaTemplate<String,String> kafka;
    @Autowired JdbcTemplate jdbc;
    @MockitoBean DependencyGateway legacyGateway;

    @AfterAll static void stop(@Autowired ConfigurableApplicationContext context) throws Exception {
        context.getBean(org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler.class).shutdown();
        context.getBean(org.springframework.kafka.config.KafkaListenerEndpointRegistry.class).stop();
        broker.stop();postgres.stop();
        try(var paths=java.nio.file.Files.walk(tls.directory)) {
            for(var path:paths.sorted(java.util.Comparator.reverseOrder()).toList())java.nio.file.Files.deleteIfExists(path);
        }
    }

    @Test void kafkaDrivesEveryStepAndDuplicateRepliesDoNotRepeatTransitionsOrGrpc() throws Exception {
        var replies=new HashMap<String,ReliableMessage>();
        var observed=new java.util.ArrayList<String>();
        try(var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBootstrapServers(),
                "group.id","test-participants-"+UUID.randomUUID(),"auto.offset.reset","earliest","enable.auto.commit",false,
                "key.deserializer",StringDeserializer.class,"value.deserializer",StringDeserializer.class))) {
            consumer.subscribe(PEERS.stream().map(peer->"obs.onboarding.commands."+peer+".v1").toList());
            ManagedChannel channel=NettyChannelBuilder.forAddress("localhost",server.getPort())
                    .sslContext(GrpcSslContexts.forClient().trustManager(tls.caCertificate.toFile())
                            .keyManager(tls.authorized.certificate().toFile(),tls.authorized.key().toFile()).build()).build();
            try {
                var api=OnboardingServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5,TimeUnit.SECONDS);
                var request=BeginOnboardingRequest.newBuilder().setIdempotencyKey("kafka-once").setSourceSystem("OLD_DBO")
                        .setSourceSubjectId("employee-1").setLegalEntityId(COMPANY).setLoginIdentifier("bank.user")
                        .setPersonal(PersonalData.newBuilder().setFirstName("Юлія").setLastName("Коваленко").setEmail("user@example.test"))
                        .setRulesVersion("migration-v1").addLegacyRoles("Accountant").addLegacyPermissions("ACCOUNTS_READ").build();
                var first=api.beginOnboarding(request);
                assertThat(first.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_RUNNING);
                assertThat(first.getActivationSecret()).isEmpty();
                var get=GetOnboardingRequest.newBuilder().setOnboardingId(first.getOnboardingId()).build();
                long deadline=System.nanoTime()+Duration.ofSeconds(40).toNanos();
                Onboarding result=first;
                while(result.getState()!=OnboardingState.ONBOARDING_STATE_COMPLETED && System.nanoTime()<deadline) {
                    for(var record:consumer.poll(Duration.ofMillis(100))) {
                        var command=ReliableMessages.decode(record.value());
                        assertThat(record.key()).isEqualTo(first.getOnboardingId());
                        assertThat(record.value()).doesNotContain("bank.user","employee-1","user@example.test",SECRET);
                        if(!replies.containsKey(command.commandId())) {
                            var props=new MessagingProperties();props.setService(command.target());props.setSchema("participant");props.setKeys(Map.of(command.target(),KEY));
                            var peer=new ReliableMessages(props);
                            var reply=peer.createResponse(command,ReliableMessages.newId(),MessageResult.success(response(command,peer.open(command))));
                            replies.put(command.commandId(),reply);observed.add(command.operation());
                        }
                        var reply=replies.get(command.commandId());
                        // Identical delivery replay must commit only one inbox and one domain transition.
                        for(int duplicate=0;duplicate<3;duplicate++)
                            kafka.send("obs.onboarding.replies.v1",command.workflowId(),ReliableMessages.encode(reply)).get(5,TimeUnit.SECONDS);
                    }
                    result=api.getOnboarding(get);
                }
                assertThat(result.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_COMPLETED);
                assertThat(result.getUserId()).isEqualTo(USER);assertThat(result.getProfileId()).isEqualTo(MEMBERSHIP);
                assertThat(result.getActivationSecret()).isEqualTo(SECRET);assertThat(result.getMigrationClassification()).isEqualTo("VIEWER");
                assertThat(result.getSourceSubjectId()).isEqualTo("employee-1");
                assertThat(result.getPendingOperation()).isEmpty();
                assertThat(observed).containsExactly("RULES_EVALUATE","CORPORATE_VALIDATE","AUTH_PROVISION","PROFILE_CREATE","CORPORATE_VALIDATE","ACCESS_GRANT","AUTH_ACTIVATION");
                assertThat(api.beginOnboarding(request)).isEqualTo(result);
                assertThat(api.resumeOnboarding(ResumeOnboardingRequest.newBuilder().setOnboardingId(first.getOnboardingId()).build())).isEqualTo(result);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM onboarding.messaging_outbox",Long.class)).isEqualTo(7);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM onboarding.messaging_inbox",Long.class)).isEqualTo(7);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM onboarding.outbox_events",Long.class)).isEqualTo(7);
                for(String event:jdbc.queryForList("SELECT payload FROM onboarding.outbox_events",String.class))
                    assertThat(event).doesNotContain(SECRET,"bank.user","employee-1","user@example.test","Юлія","Коваленко");
                verifyNoInteractions(legacyGateway);
            } finally { channel.shutdownNow().awaitTermination(5,TimeUnit.SECONDS); }
        }
    }

    private byte[] response(ReliableMessage command,byte[] body) throws Exception {
        return switch(command.operation()) {
            case "RULES_EVALUATE" -> {
                var input=EvaluateMigrationRequest.parseFrom(body);assertThat(input.getRulesVersion()).isEqualTo("migration-v1");
                yield EvaluateMigrationResponse.newBuilder().setRulesVersion(input.getRulesVersion()).setClassification("VIEWER")
                        .setPolicy(MembershipPolicy.newBuilder().setPositionDisplayName("Viewer")).build().toByteArray();
            }
            case "CORPORATE_VALIDATE" -> {
                assertThat(ReadClientRequest.parseFrom(body).getClientId()).isEqualTo(COMPANY);
                yield CorporateClient.newBuilder().setClientId(COMPANY).setState(ClientState.CLIENT_STATE_ACTIVE).setRevision(1)
                        .setDetails(ClientDetails.newBuilder().setLegalName("Компанія1")).build().toByteArray();
            }
            case "AUTH_PROVISION" -> {
                var input=ProvisionCustomerIdentityRequest.parseFrom(body);assertThat(input.getIdempotencyKey()).isEqualTo(command.commandId());
                yield ProvisionCustomerIdentityResponse.newBuilder().setUserId(USER).setStatus(IdentityStatus.IDENTITY_STATUS_PENDING_ACTIVATION).build().toByteArray();
            }
            case "PROFILE_CREATE" -> {
                var input=CreateUserRequest.parseFrom(body);assertThat(input.getIdempotencyKey()).isEqualTo(command.commandId());assertThat(input.getUserId()).isEqualTo(USER);
                yield UserProfile.newBuilder().setUserId(USER).setPersonal(input.getPersonal()).setVersion(1).build().toByteArray();
            }
            case "ACCESS_GRANT" -> {
                var input=GrantMembershipRequest.parseFrom(body);assertThat(input.getIdempotencyKey()).isEqualTo(command.commandId());
                assertThat(input.getPolicy().getRolesCount()).isZero();assertThat(input.getPolicy().getOverridesCount()).isZero();
                yield AccessMembership.newBuilder().setProfileId(MEMBERSHIP).setUserId(USER).setLegalEntityId(COMPANY)
                        .setStatus(MembershipStatus.MEMBERSHIP_STATUS_ACTIVE).setRevision(1).setPolicy(input.getPolicy()).build().toByteArray();
            }
            case "AUTH_ACTIVATION" -> {
                var input=IssueActivationGrantRequest.parseFrom(body);assertThat(input.getIdempotencyKey()).isEqualTo(command.commandId());assertThat(input.getLoginIdentifier()).isEqualTo("bank.user");
                yield IssueActivationGrantResponse.newBuilder().setActivationSecret(SECRET).setExpiresAt(InputValidation.timestamp(Instant.now().plusSeconds(600))).build().toByteArray();
            }
            default -> throw new IllegalArgumentException("UNEXPECTED_COMMAND");
        };
    }
}
