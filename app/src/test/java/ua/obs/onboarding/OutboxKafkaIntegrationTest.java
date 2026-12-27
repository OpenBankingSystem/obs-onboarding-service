package ua.obs.onboarding;

import static org.assertj.core.api.Assertions.*;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import ua.obs.access.api.v1.MembershipPolicy;
import ua.obs.onboarding.api.v1.BeginOnboardingRequest;
import ua.obs.onboarding.api.v1.OnboardingEvent;
import ua.obs.userprofile.api.v1.PersonalData;

/** Real DB, broker, relay and production @KafkaListener; no dependency RPCs are needed here. */
class OutboxKafkaIntegrationTest {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");
    static final KafkaContainer broker = new KafkaContainer("apache/kafka-native:3.8.0");
    static JdbcTemplate jdbc;
    static JdbcClient client;
    static PlatformTransactionManager transactions;
    static UuidV7Generator ids;
    WorkflowStore workflows;
    OutboxStore outbox;
    String topic;
    OutboxProperties properties;

    @BeforeAll static void start() {
        postgres.start(); broker.start();
        var datasource = new DriverManagerDataSource(postgres.getJdbcUrl(),postgres.getUsername(),postgres.getPassword());
        Flyway.configure().dataSource(datasource).schemas("onboarding").defaultSchema("onboarding").load().migrate();
        jdbc = new JdbcTemplate(datasource); client = JdbcClient.create(datasource);
        transactions = new JdbcTransactionManager(datasource); ids = new UuidV7Generator(Clock.systemUTC());
    }

    @AfterAll static void stop() { broker.stop(); postgres.stop(); }

    @BeforeEach void reset() {
        jdbc.execute("TRUNCATE onboarding.workflows,onboarding.audit_events,onboarding.outbox_events,onboarding.processed_events,onboarding.event_projection,onboarding.migration_batches,onboarding.migration_employee_reservations,onboarding.messaging_inbox,onboarding.messaging_outbox,onboarding.audit_outbox");
        topic = "onboarding-test-" + UUID.randomUUID();
        properties = new OutboxProperties(false,topic,Duration.ofMillis(100),50,Duration.ofSeconds(30),
                Duration.ofSeconds(5),Duration.ofMillis(100),Duration.ofSeconds(1));
        var centralAudit = new ua.obs.onboarding.audit.AuditTrail(new ua.obs.onboarding.audit.AuditEventFactory("obs-onboarding-service"),
                new ua.obs.messaging.AuditOutboxStore(jdbc.getDataSource(), transactions, "onboarding"));
        workflows = new WorkflowStore(client,ids,transactions,centralAudit);
        outbox = new OutboxStore(client,transactions,properties);
    }

    @Test void outboxInsertFailureRollsBackWorkflowMutationAndAudit() {
        rejectOutboxInserts();
        try {
            assertThatThrownBy(() -> create("create-rollback")).isInstanceOf(RuntimeException.class);
            assertThat(count("workflows")).isZero();
            assertThat(count("audit_events")).isZero();
            assertThat(count("outbox_events")).isZero();
        } finally { allowOutboxInserts(); }

        var created = create("advance-rollback");
        var claimed = workflows.claim(created.caller(),created.id(),ids.nextId()).orElseThrow();
        rejectOutboxInserts();
        try {
            assertThatThrownBy(() -> workflows.advance(claimed,1,UUID.fromString(FakeDependencies.USER),null,null,null))
                    .isInstanceOf(RuntimeException.class);
            var persisted = workflows.owned(claimed.caller(),claimed.id());
            assertThat(persisted.completedStep()).isZero();
            assertThat(persisted.user()).isNull();
            assertThat(persisted.eventSequence()).isEqualTo(2);
            assertThat(count("audit_events")).isEqualTo(2);
            assertThat(count("outbox_events")).isEqualTo(2);
        } finally { allowOutboxInserts(); }
        assertThat(workflows.advance(claimed,1,UUID.fromString(FakeDependencies.USER),null,null,null)).isPresent();
        assertThat(count("outbox_events")).isEqualTo(3);
    }

    @Test void expiredDeliveryLeaseRecoversSameEventAndFencesStaleWorkerWhilePreservingSequence() {
        var workflow = create("delivery-fence");
        workflows.claim(workflow.caller(),workflow.id(),ids.nextId()).orElseThrow();
        var old = outbox.claim().orElseThrow();
        assertThat(old.eventSequence()).isEqualTo(1);
        assertThat(outbox.claim()).isEmpty(); // Sequence 2 cannot pass the leased sequence 1.
        jdbc.update("UPDATE onboarding.outbox_events SET lease_until=clock_timestamp()-interval '1 second' WHERE id=?",old.id());
        var replacement = outbox.claim().orElseThrow();
        assertThat(replacement.id()).isEqualTo(old.id());
        assertThat(replacement.payload()).isEqualTo(old.payload());
        assertThat(replacement.leaseOwner()).isNotEqualTo(old.leaseOwner());
        assertThat(replacement.attempts()).isEqualTo(2);
        assertThat(outbox.published(old)).isFalse();
        assertThat(outbox.retry(old)).isFalse();
        assertThat(outbox.retry(replacement)).isTrue();
        assertThat(jdbc.queryForObject("SELECT available_at>clock_timestamp() FROM onboarding.outbox_events WHERE id=?",Boolean.class,old.id())).isTrue();
        assertThat(outbox.claim()).isEmpty(); // Pending retry of sequence 1 still blocks sequence 2.
        makeDue();
        var retry = outbox.claim().orElseThrow();
        assertThat(retry.id()).isEqualTo(old.id());
        assertThat(outbox.published(retry)).isTrue();
        var second = outbox.claim().orElseThrow();
        assertThat(second.eventSequence()).isEqualTo(2);
        assertThat(outbox.published(second)).isTrue();
        assertThat(outbox.claim()).isEmpty();
        assertThat(outbox.retryDelayMillis(1)).isEqualTo(100);
        assertThat(outbox.retryDelayMillis(4)).isEqualTo(800);
        assertThat(outbox.retryDelayMillis(Integer.MAX_VALUE)).isEqualTo(1000);
    }

    @Test void unavailableBrokerLeavesEventForDurableRetryAndRealBrokerRecovery() throws Exception {
        createTopic();
        create("broker-outage");
        String payload = jdbc.queryForObject("SELECT payload FROM onboarding.outbox_events",String.class);
        var unavailableFactory = producerFactory("127.0.0.1:1");
        try {
            new OutboxPublisher(outbox,new KafkaTemplate<>(unavailableFactory),properties).publishPending();
        } finally { unavailableFactory.destroy(); }
        assertThat(jdbc.queryForObject("SELECT state FROM onboarding.outbox_events",String.class)).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject("SELECT attempts FROM onboarding.outbox_events",Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT published_at FROM onboarding.outbox_events",Instant.class)).isNull();
        assertThat(jdbc.queryForObject("SELECT payload FROM onboarding.outbox_events",String.class)).isEqualTo(payload);
        makeDue();
        try (var listener = listenerContext()) {
            var availableFactory = producerFactory(broker.getBootstrapServers());
            try {
                new OutboxPublisher(outbox,new KafkaTemplate<>(availableFactory),properties).publishPending();
                await(() -> count("processed_events") == 1);
            } finally { availableFactory.destroy(); }
            assertThat(jdbc.queryForObject("SELECT state FROM onboarding.outbox_events",String.class)).isEqualTo("PUBLISHED");
            assertThat(jdbc.queryForObject("SELECT attempts FROM onboarding.outbox_events",Integer.class)).isEqualTo(2);
        }
    }

    @Test void actualRelayAndKafkaListenerCommitSnapshotsOnceAcrossDuplicateRedeliveryAndRestart() throws Exception {
        createTopic();
        var completed = complete("broker-end-to-end");
        List<String> payloads = jdbc.queryForList("SELECT payload FROM onboarding.outbox_events ORDER BY event_sequence",String.class);
        var producerFactory = producerFactory(broker.getBootstrapServers());
        var kafka = new KafkaTemplate<>(producerFactory);
        try {
            try (var listener = listenerContext()) {
                new OutboxPublisher(outbox,kafka,properties).publishPending();
                await(() -> count("processed_events") == 7);
                assertThat(jdbc.queryForObject("SELECT count(*) FROM onboarding.outbox_events WHERE state='PUBLISHED'",Long.class)).isEqualTo(7);
                assertCompletedProjection(completed.id());
            }
            // New listener instance and DB inbox must retain the duplicate identities after restart.
            try (var restarted = listenerContext()) {
                for (String payload:payloads) kafka.send(topic,completed.id().toString(),payload).get(5,TimeUnit.SECONDS);
                awaitCommitted(restarted,14);
                assertThat(count("processed_events")).isEqualTo(7);
                assertThat(count("event_projection")).isEqualTo(1);
                assertCompletedProjection(completed.id());
            }
        } finally { producerFactory.destroy(); }
    }

    @Test void springBootKafkaWiresEnabledPublisherAndConsumer() throws Exception {
        createTopic();
        create("boot-wiring");
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
                .withUserConfiguration(OnboardingKafkaProducerConfiguration.class,OutboxStore.class,OutboxPublisher.class,OnboardingEventKafkaConfiguration.class,
                        OnboardingEventConsumer.class,OnboardingEventProjectionStore.class)
                .withBean(JdbcClient.class,() -> client)
                .withBean(PlatformTransactionManager.class,() -> transactions)
                .withBean(OutboxProperties.class,() -> properties)
                .withPropertyValues("onboarding.outbox.enabled=true","onboarding.events.consumer-enabled=true",
                        "onboarding.outbox.topic="+topic,"onboarding.outbox.poll-interval=1h","spring.kafka.bootstrap-servers="+broker.getBootstrapServers(),
                        "spring.kafka.producer.key-serializer="+StringSerializer.class.getName(),
                        "spring.kafka.producer.value-serializer="+StringSerializer.class.getName(),
                        "spring.kafka.producer.acks=all","spring.kafka.producer.properties.enable.idempotence=true",
                        "spring.kafka.producer.properties.max.block.ms=5000",
                        "spring.kafka.producer.properties.delivery.timeout.ms=5000",
                        "spring.kafka.producer.properties.request.timeout.ms=2000",
                        "spring.kafka.producer.properties.linger.ms=0",
                        "spring.kafka.consumer.key-deserializer="+StringDeserializer.class.getName(),
                        "spring.kafka.consumer.value-deserializer="+StringDeserializer.class.getName(),
                        "spring.kafka.consumer.enable-auto-commit=false","spring.kafka.consumer.auto-offset-reset=earliest")
                .run(context -> {
                    assertThat(context).hasNotFailed().hasSingleBean(OutboxPublisher.class).hasSingleBean(OnboardingEventConsumer.class);
                    context.getBean(OutboxPublisher.class).publishPending();
                    assertThatCode(() -> await(() -> count("processed_events")==1)).doesNotThrowAnyException();
                    assertThat(jdbc.queryForObject("SELECT state FROM onboarding.outbox_events",String.class)).isEqualTo("PUBLISHED");
                });
    }

    @Test void projectionUsesDurableIdentityAndMonotonicSequenceAndAcknowledgesOnlyAfterCommit() {
        complete("inbox");
        var events = jdbc.queryForList("SELECT payload FROM onboarding.outbox_events ORDER BY event_sequence",String.class)
                .stream().map(OnboardingEventCodec::decode).toList();
        var projection = new OnboardingEventProjectionStore(client,transactions);
        assertThat(projection.apply(events.getLast())).isTrue();
        assertThat(projection.apply(events.getFirst())).isTrue();
        assertThat(new OnboardingEventProjectionStore(client,transactions).apply(events.getLast())).isFalse();
        assertCompletedProjection(UUID.fromString(events.getLast().getOnboardingId()));
        assertThatThrownBy(() -> projection.apply(events.getFirst().toBuilder().setOccurredAt(
                InputValidation.timestamp(Instant.now().plusSeconds(1))).build())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> projection.apply(events.getFirst().toBuilder().setEventId(ids.nextId().toString()).build()))
                .isInstanceOf(IllegalStateException.class);
        assertThat(count("processed_events")).isEqualTo(2);

        var event = events.get(1);
        var acknowledgment = new AtomicInteger();
        var consumer = new OnboardingEventConsumer(projection);
        var record = new ConsumerRecord<>(topic,0,1,event.getOnboardingId(),OnboardingEventCodec.encode(event));
        new TransactionTemplate(transactions).executeWithoutResult(tx -> {
            consumer.accept(record,() -> {
                // A separate transaction sees the inbox before the offset can be acknowledged.
                var separate = new TransactionTemplate(transactions);
                separate.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
                separate.executeWithoutResult(inner -> assertThat(count("processed_events")).isEqualTo(3));
                acknowledgment.incrementAndGet();
            });
            tx.setRollbackOnly();
        });
        assertThat(acknowledgment.get()).isEqualTo(1);
        assertThat(count("processed_events")).isEqualTo(3);

        jdbc.execute("ALTER TABLE onboarding.event_projection ADD CONSTRAINT reject_projection_updates CHECK (false) NOT VALID");
        try {
            var next = events.get(2);
            assertThatThrownBy(() -> consumer.accept(new ConsumerRecord<>(topic,0,2,next.getOnboardingId(),
                    OnboardingEventCodec.encode(next)),acknowledgment::incrementAndGet)).isInstanceOf(IllegalStateException.class);
            assertThat(acknowledgment.get()).isEqualTo(1);
            assertThat(count("processed_events")).isEqualTo(3);
        } finally { jdbc.execute("ALTER TABLE onboarding.event_projection DROP CONSTRAINT reject_projection_updates"); }
        var malformed = events.getFirst().toBuilder().setSchemaVersion(2).build();
        assertThatThrownBy(() -> consumer.accept(new ConsumerRecord<>(topic,0,3,malformed.getOnboardingId(),
                OnboardingEventCodec.encode(malformed)),acknowledgment::incrementAndGet)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> consumer.accept(new ConsumerRecord<>(topic,0,4,"wrong-workflow-key",
                OnboardingEventCodec.encode(events.getFirst())),acknowledgment::incrementAndGet)).isInstanceOf(IllegalStateException.class);
        assertThat(acknowledgment.get()).isEqualTo(1);
        assertThat(count("processed_events")).isEqualTo(3);
    }

    WorkflowStore.Row create(String key) {
        var request = BeginOnboardingRequest.newBuilder().setIdempotencyKey(key).setLegalEntityId("01900000-0000-7000-8000-000000000011")
                .setLoginIdentifier("bank.user").setSourceSystem("BANK_CUSTOMERS").setSourceSubjectId("opaque-subject-1")
                .setPersonal(PersonalData.newBuilder().setFirstName("Юлія").setLastName("Коваленко").setEmail("user@example.test"))
                .setMembershipPolicy(MembershipPolicy.newBuilder().addRoles("OWNER")).build();
        return workflows.create("spiffe://obs.test/customer-provisioning",key,"approved-"+key,request);
    }

    WorkflowStore.Row complete(String key) {
        var row = create(key);
        row = workflows.claim(row.caller(),row.id(),ids.nextId()).orElseThrow();
        for (int step = 1; step <= 5; step++) {
            row = workflows.advance(row,step,step==1 ? UUID.fromString(FakeDependencies.USER) : null,
                    step==4 ? UUID.fromString(FakeDependencies.PROFILE) : null,step==5 ? new byte[] {1,2,3} : null,
                    step==5 ? Instant.now().plusSeconds(600) : null).orElseThrow();
        }
        return row;
    }

    void assertCompletedProjection(UUID id) {
        var result = jdbc.queryForMap("SELECT workflow_id,last_sequence,state,completed_step,user_id,profile_id FROM onboarding.event_projection");
        assertThat(result).containsEntry("workflow_id",id).containsEntry("last_sequence",7L)
                .containsEntry("state","COMPLETED").containsEntry("completed_step",5)
                .containsEntry("user_id",UUID.fromString(FakeDependencies.USER)).containsEntry("profile_id",UUID.fromString(FakeDependencies.PROFILE));
    }

    AnnotationConfigApplicationContext listenerContext() {
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("integration",Map.of(
                "onboarding.outbox.topic",topic,"onboarding.events.consumer-enabled","true",
                "onboarding.events.consumer-group","obs-onboarding-projection-v1")));
        context.registerBean(JdbcClient.class,() -> client);
        context.registerBean(PlatformTransactionManager.class,() -> transactions);
        context.registerBean(ConsumerFactory.class,() -> new DefaultKafkaConsumerFactory<Object,Object>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,broker.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest")));
        context.register(KafkaHarness.class,OnboardingEventKafkaConfiguration.class,OnboardingEventConsumer.class,OnboardingEventProjectionStore.class);
        context.refresh();
        return context;
    }

    @Configuration(proxyBeanMethods=false) @EnableKafka static class KafkaHarness { }

    DefaultKafkaProducerFactory<String,String> producerFactory(String bootstrapServers) {
        var config = new HashMap<String,Object>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG,"all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,true);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,5000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,5000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,2000);
        config.put(ProducerConfig.LINGER_MS_CONFIG,0);
        return new DefaultKafkaProducerFactory<>(config);
    }

    void createTopic() throws Exception {
        try (var admin = AdminClient.create(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,broker.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic,3,(short)1))).all().get(10,TimeUnit.SECONDS);
        }
    }

    void awaitCommitted(AnnotationConfigApplicationContext context,long expectedRecords) throws Exception {
        var registry = context.getBean(KafkaListenerEndpointRegistry.class);
        await(() -> registry.getAllListenerContainers().stream().anyMatch(c -> c.getAssignedPartitions()!=null && !c.getAssignedPartitions().isEmpty()));
        try (var admin = AdminClient.create(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,broker.getBootstrapServers()))) {
            await(() -> {
                try {
                    return admin.listConsumerGroupOffsets("obs-onboarding-projection-v1").partitionsToOffsetAndMetadata()
                            .get(2,TimeUnit.SECONDS).entrySet().stream().filter(e -> e.getKey().topic().equals(topic))
                            .mapToLong(e -> e.getValue().offset()).sum() >= expectedRecords;
                } catch (Exception ex) { return false; }
            });
        }
    }

    static void await(BooleanSupplier assertion) throws Exception {
        long deadline = System.nanoTime()+Duration.ofSeconds(20).toNanos();
        while (!assertion.getAsBoolean() && System.nanoTime()<deadline) Thread.sleep(50);
        assertThat(assertion.getAsBoolean()).as("Kafka processing completed before timeout").isTrue();
    }

    static long count(String table) { return jdbc.queryForObject("SELECT count(*) FROM onboarding."+table,Long.class); }
    static void rejectOutboxInserts() { jdbc.execute("ALTER TABLE onboarding.outbox_events ADD CONSTRAINT reject_test_outbox CHECK (false) NOT VALID"); }
    static void allowOutboxInserts() { jdbc.execute("ALTER TABLE onboarding.outbox_events DROP CONSTRAINT reject_test_outbox"); }
    static void makeDue() { jdbc.update("UPDATE onboarding.outbox_events SET available_at=clock_timestamp()-interval '1 second' WHERE state='PENDING'"); }
}
