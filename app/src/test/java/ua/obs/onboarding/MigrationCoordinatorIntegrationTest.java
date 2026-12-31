package ua.obs.onboarding;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.google.protobuf.MessageLite;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import ua.obs.access.api.v1.AccessMembership;
import ua.obs.access.api.v1.GrantMembershipRequest;
import ua.obs.access.api.v1.MembershipPolicy;
import ua.obs.access.api.v1.MembershipStatus;
import ua.obs.access.api.v1.PermissionEffect;
import ua.obs.access.api.v1.PermissionRule;
import ua.obs.auth.api.v1.IdentityStatus;
import ua.obs.auth.api.v1.IssueActivationGrantRequest;
import ua.obs.auth.api.v1.IssueActivationGrantResponse;
import ua.obs.auth.api.v1.ProvisionCustomerIdentityRequest;
import ua.obs.auth.api.v1.ProvisionCustomerIdentityResponse;
import ua.obs.messaging.MessageResult;
import ua.obs.messaging.MessagingProperties;
import ua.obs.messaging.ReliableKafkaStore;
import ua.obs.messaging.ReliableMessage;
import ua.obs.messaging.ReliableMessages;
import ua.obs.onboarding.api.v1.BeginCompanyMigrationRequest;
import ua.obs.onboarding.api.v1.BeginOnboardingRequest;
import ua.obs.onboarding.api.v1.MigrationEmployee;
import ua.obs.onboarding.api.v1.OnboardingState;
import ua.obs.onboarding.corporatewire.v1.BankClientReference;
import ua.obs.onboarding.corporatewire.v1.BusinessIdentifier;
import ua.obs.onboarding.corporatewire.v1.ClientDetails;
import ua.obs.onboarding.corporatewire.v1.ClientKind;
import ua.obs.onboarding.corporatewire.v1.ClientState;
import ua.obs.onboarding.corporatewire.v1.CorporateClient;
import ua.obs.onboarding.corporatewire.v1.IdentifierScheme;
import ua.obs.onboarding.corporatewire.v1.ReadClientRequest;
import ua.obs.onboarding.corporatewire.v1.RegisterClientRequest;
import ua.obs.rules.api.v1.EvaluateMigrationRequest;
import ua.obs.rules.api.v1.EvaluateMigrationResponse;
import ua.obs.userprofile.api.v1.CreateUserRequest;
import ua.obs.userprofile.api.v1.PersonalData;
import ua.obs.userprofile.api.v1.UserProfile;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Coordinator invariants against real PostgreSQL and the encrypted production inbox/outbox path. */
class MigrationCoordinatorIntegrationTest {
    static final String BANK = "spiffe://obs.test/bank-migration";
    static final String OTHER_BANK = "spiffe://obs.test/other-bank-migration";
    static final String VERSION = "migration-v1";
    static final UUID COMPANY = uuid(11);
    static final String RECEIPT_KEY = Base64.getEncoder().encodeToString(new byte[32]);
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");
    static DriverManagerDataSource datasource;
    static JdbcTemplate db;
    static JdbcClient jdbc;
    static PlatformTransactionManager transactions;
    final Clock clock = Clock.systemUTC();
    WorkflowStore workflows;
    MigrationCoordinator coordinator;
    ReliableKafkaStore messaging;
    ReliableMessages envelopes;
    ReceiptCodec receipts;
    OnboardingWorkflow api;
    DependencyGateway remote;
    Map<String, String> keys;

    @BeforeAll static void start() {
        postgres.start();
        datasource = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Flyway.configure().dataSource(datasource).schemas("onboarding").defaultSchema("onboarding").load().migrate();
        db = new JdbcTemplate(datasource);
        jdbc = JdbcClient.create(datasource);
        transactions = new JdbcTransactionManager(datasource);
    }
    @AfterAll static void stop() { postgres.stop(); }

    @BeforeEach void reset() {
        db.execute("TRUNCATE onboarding.workflows,onboarding.migration_batches,onboarding.migration_employee_reservations,"
                + "onboarding.audit_events,onboarding.outbox_events,onboarding.processed_events,onboarding.event_projection,"
                + "onboarding.messaging_inbox,onboarding.messaging_outbox,onboarding.audit_outbox");
        keys = new LinkedHashMap<>();
        int index = 1;
        for (String peer : List.of("rules", "corporate", "auth", "profile", "access")) {
            byte[] bytes = new byte[32]; java.util.Arrays.fill(bytes, (byte)index++);
            keys.put(peer, Base64.getEncoder().encodeToString(bytes));
        }
        var properties = properties("onboarding");
        envelopes = new ReliableMessages(properties);
        messaging = new ReliableKafkaStore(datasource, transactions, properties, envelopes);
        var ids = new UuidV7Generator(clock);
        var centralAudit = new ua.obs.onboarding.audit.AuditTrail(new ua.obs.onboarding.audit.AuditEventFactory("obs-onboarding-service"),
                new ua.obs.messaging.AuditOutboxStore(db.getDataSource(), transactions, "onboarding"));
        workflows = new WorkflowStore(jdbc, ids, transactions, centralAudit);
        receipts = new ReceiptCodec(new OnboardingProperties(Set.of(BANK), RECEIPT_KEY));
        coordinator = new MigrationCoordinator(jdbc, workflows, messaging, envelopes, transactions, receipts, ids, clock, centralAudit);
        remote = mock(DependencyGateway.class);
        var beans = new StaticListableBeanFactory(); beans.addBean("migration", coordinator);
        api = new OnboardingWorkflow(workflows, remote, receipts, ids, clock, beans.getBeanProvider(MigrationCoordinator.class),
                beans.getBeanProvider(ua.obs.onboarding.opening.OpeningProvider.class));
    }

    @Test void selectedOwnerRegularLegalAndAccountantCompleteWithExactPoliciesAndBoundReceipts() throws Exception {
        var snapshot = snapshot("company-one", "Owner", "Reqular", "Legal", "Accountant");
        UUID batch = coordinator.beginBatch(BANK, snapshot);
        var register = current(batch);
        assertThat(register.operation()).isEqualTo("CORPORATE_REGISTER_ACTIVE");
        var command = RegisterClientRequest.parseFrom(envelopes.open(register));
        assertThat(command.getIdempotencyKey()).isEqualTo(register.commandId());
        assertThat(command.getDetails()).isEqualTo(snapshot.getCompanyDetails());
        assertThat(BeginCompanyMigrationRequest.parseFrom(db.queryForObject(
                "SELECT request FROM onboarding.migration_batches WHERE id=?", byte[].class, batch))).isEqualTo(snapshot);
        var companyReply = reply(register, company());
        deliver(companyReply);
        var children = children(batch);
        assertThat(children).hasSize(4);
        assertThat(count("migration_employee_reservations")).isEqualTo(4);
        assertThat(coordinator.beginBatch(BANK, snapshot)).isEqualTo(batch);
        assertThat(messaging.accept(companyReply)).isFalse();
        assertThat(count("workflows")).isEqualTo(4);

        for (int i = 0; i < children.size(); i++) {
            UUID workflow = children.get(i);
            var stored = BeginOnboardingRequest.parseFrom(workflows.owned(BANK, workflow).request());
            String legacy = stored.getLegacyRoles(0);
            var evaluate = current(workflow);
            var rulesInput = EvaluateMigrationRequest.parseFrom(envelopes.open(evaluate));
            assertThat(rulesInput.getLegacyRolesList()).containsExactly(legacy);
            assertThat(rulesInput.getLegacyPermissionsList()).containsExactly("LEGACY_ACCOUNTS_ADMIN", "LEGACY_PAYMENTS_APPROVE");
            assertThat(rulesInput.getRulesVersion()).isEqualTo(VERSION);
            var policy = decision(legacy);
            deliver(reply(evaluate, policy));
            deliver(reply(current(workflow), company()));

            var provision = current(workflow);
            var identityInput = ProvisionCustomerIdentityRequest.parseFrom(envelopes.open(provision));
            assertThat(identityInput.getIdempotencyKey()).isEqualTo(provision.commandId());
            assertThat(identityInput.getSourceSubjectId()).isEqualTo(stored.getSourceSubjectId());
            UUID user = uuid(100 + i);
            deliver(reply(provision, ProvisionCustomerIdentityResponse.newBuilder().setUserId(user.toString())
                    .setStatus(IdentityStatus.IDENTITY_STATUS_PENDING_ACTIVATION).build()));

            var profile = current(workflow);
            var profileInput = CreateUserRequest.parseFrom(envelopes.open(profile));
            assertThat(profileInput.getIdempotencyKey()).isEqualTo(profile.commandId());
            assertThat(profileInput.getPersonal()).isEqualTo(stored.getPersonal());
            assertThat(profileInput.getUserId()).isEqualTo(user.toString());
            deliver(reply(profile, UserProfile.newBuilder().setUserId(user.toString()).setVersion(1).build()));
            var validate = current(workflow);
            assertThat(ReadClientRequest.parseFrom(envelopes.open(validate)).getClientId()).isEqualTo(COMPANY.toString());
            deliver(reply(validate, company()));

            var grant = current(workflow);
            var access = GrantMembershipRequest.parseFrom(envelopes.open(grant));
            assertThat(access.getIdempotencyKey()).isEqualTo(grant.commandId());
            assertThat(access.getLegalEntityId()).isEqualTo(COMPANY.toString());
            assertThat(access.getPolicy()).isEqualTo(policy.getPolicy());
            assertThat(access.getPolicy().getRolesList()).isEmpty();
            int expected = legacy.equals("Owner") ? 15 : legacy.equals("Accountant") ? 0 : 3;
            assertThat(access.getPolicy().getOverridesCount()).isEqualTo(expected);
            UUID profileId = uuid(200 + i);
            deliver(reply(grant, AccessMembership.newBuilder().setUserId(user.toString()).setProfileId(profileId.toString())
                    .setLegalEntityId(COMPANY.toString()).setStatus(MembershipStatus.MEMBERSHIP_STATUS_ACTIVE)
                    .setRevision(1).setPolicy(access.getPolicy()).build()));

            var activationCommand = current(workflow);
            var activationInput = IssueActivationGrantRequest.parseFrom(envelopes.open(activationCommand));
            assertThat(activationInput.getIdempotencyKey()).isEqualTo(activationCommand.commandId());
            assertThat(activationInput.getLoginIdentifier()).isEqualTo(stored.getLoginIdentifier());
            var activation = activation(i);
            var activationReply = reply(activationCommand, activation);
            deliver(activationReply);
            var state = workflows.owned(BANK, workflow);
            assertThat(state.state()).isEqualTo("COMPLETED");
            assertThat(state.completedStep()).isEqualTo(5);
            assertThat(receipts.open(workflow, BANK, state.encryptedReceipt())).isEqualTo(activation);
            assertThat(new String(state.encryptedReceipt(), StandardCharsets.UTF_8)).doesNotContain(activation.getActivationSecret());
            assertThat(api.get(BANK, workflow.toString()).getActivationSecret()).isEqualTo(activation.getActivationSecret());
            assertThat(api.resume(BANK, workflow.toString()).getActivationSecret()).isEqualTo(activation.getActivationSecret());
            assertThatThrownBy(() -> receipts.open(workflow, OTHER_BANK, state.encryptedReceipt())).isInstanceOf(IllegalStateException.class);
            assertThat(messaging.accept(activationReply)).isFalse();
        }
        var result = api.getBatch(BANK, batch.toString());
        assertThat(result.getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_COMPLETED);
        assertThat(result.getEmployeesList()).hasSize(4).allSatisfy(e -> {
            assertThat(e.getLegalEntityId()).isEqualTo(COMPANY.toString());
            assertThat(e.getActivationSecret()).isNotBlank();
            assertThat(e.getPendingOperation()).isEmpty();
        });
        assertThat(db.queryForObject("SELECT state FROM onboarding.migration_batches WHERE id=?", String.class, batch)).isEqualTo("COMPLETED");
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.audit_outbox WHERE payload::jsonb->>'action'='COMPANY_MIGRATION_CREATED' AND payload::jsonb->'resource'->>'id'=?",Long.class,batch.toString())).isEqualTo(1);
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.audit_outbox WHERE payload::jsonb->>'action'='COMPANY_MIGRATION_COMPLETED' AND payload::jsonb->'resource'->>'id'=?",Long.class,batch.toString())).isEqualTo(1);
        assertThat(db.queryForList("SELECT payload FROM onboarding.audit_outbox",String.class)).allSatisfy(payload -> assertThat(payload).doesNotContain("activationSecret","@example.test","old-employee-"));
        assertThat(count("messaging_outbox")).isEqualTo(29);
        assertThat(count("messaging_inbox")).isEqualTo(29);
        assertThat(count("outbox_events")).isEqualTo(28);
        assertThat(db.queryForList("SELECT payload FROM onboarding.outbox_events", String.class))
                .allSatisfy(payload -> assertThat(payload).doesNotContain("LEGACY_ACCOUNTS_ADMIN", "old-employee-", "@example.test"));
        verifyNoInteractions(remote);
    }

    @Test void auditInsertFailureRollsBackParentBatchAndItsCommands() {
        db.execute("ALTER TABLE onboarding.audit_outbox ADD CONSTRAINT reject_batch_audit CHECK (false) NOT VALID");
        try {
            assertThatThrownBy(() -> coordinator.beginBatch(BANK,snapshot("failed-audit","Owner"))).isInstanceOf(RuntimeException.class);
            assertThat(count("migration_batches")).isZero();assertThat(count("migration_employee_reservations")).isZero();assertThat(count("messaging_outbox")).isZero();assertThat(count("audit_outbox")).isZero();
        } finally { db.execute("ALTER TABLE onboarding.audit_outbox DROP CONSTRAINT reject_batch_audit"); }
    }

    @Test void corporateCanonicalizationPreservesApprovedSnapshotAndAllowsFanout() {
        var raw=details().toBuilder().setLegalName(" Компанія1 ")
                .setIdentifier(details().getIdentifier().toBuilder().setCountryCode("ua").setValue(" 12345678 "))
                .setBankReference(details().getBankReference().toBuilder().setProviderCode(" BANK_CORE ").setBankClientId(" company-one "));
        var approved=snapshot("canonical-company","Owner").toBuilder().setCompanyDetails(raw).build();
        UUID batch=coordinator.beginBatch(BANK,approved);
        deliver(reply(current(batch),company()));
        assertThat(children(batch)).hasSize(1);
        assertThat(snapshotBytes(batch)).isEqualTo(approved.toByteArray());
        assertThat(current(children(batch).getFirst()).operation()).isEqualTo("RULES_EVALUATE");
    }

    @Test void failedFirstCommandInsertRollsBackEntireApprovedSnapshotAndReservations() {
        rejectOutbox();
        try {
            assertThatThrownBy(() -> coordinator.beginBatch(BANK, snapshot("atomic-submit", "Owner", "Accountant")))
                    .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
            assertThat(count("migration_batches")).isZero();
            assertThat(count("migration_employee_reservations")).isZero();
            assertThat(count("messaging_outbox")).isZero();
            assertThat(count("workflows")).isZero();
        } finally { allowOutbox(); }
        coordinator.beginBatch(BANK, snapshot("atomic-submit", "Owner", "Accountant"));
        assertThat(count("migration_batches")).isEqualTo(1);
        assertThat(count("migration_employee_reservations")).isEqualTo(2);
        assertThat(count("messaging_outbox")).isEqualTo(1);
    }

    @Test void fanoutFailureKeepsCompanyReplyDurableAndRollsBackAllChildrenUntilRetry() throws Exception {
        var snapshot = snapshot("atomic-fanout", "Owner", "Reqular", "Legal", "Accountant");
        UUID batch = coordinator.beginBatch(BANK, snapshot);
        var command = current(batch);
        var reply = reply(command, company());
        assertThat(messaging.accept(reply)).isTrue();
        rejectOutbox();
        try {
            assertThat(messaging.processOne(coordinator)).isTrue();
            assertThat(count("workflows")).isZero();
            assertThat(count("outbox_events")).isZero();
            assertThat(count("audit_events")).isZero();
            assertThat(count("messaging_outbox")).isEqualTo(1);
            assertThat(current(batch)).isEqualTo(command);
            assertThat(db.queryForObject("SELECT state FROM onboarding.messaging_inbox WHERE message_id=?", String.class,
                    UUID.fromString(reply.messageId()))).isEqualTo("PENDING");
        } finally { allowOutbox(); }
        makeInboxDue();
        assertThat(messaging.processOne(coordinator)).isTrue();
        assertThat(children(batch)).hasSize(4);
        assertThat(count("messaging_outbox")).isEqualTo(5);
        assertThat(count("outbox_events")).isEqualTo(8);
        assertThat(messaging.accept(reply)).isFalse();
        assertThat(count("workflows")).isEqualTo(4);
        assertThat(BeginCompanyMigrationRequest.parseFrom(snapshotBytes(batch))).isEqualTo(snapshot);
    }

    @Test void requestReplayAndGlobalReservationsRejectChangedOrForeignDuplicateEmployees() {
        var snapshot = snapshot("reserved", "Owner");
        UUID batch = coordinator.beginBatch(BANK, snapshot);
        assertThat(coordinator.beginBatch(BANK, snapshot)).isEqualTo(batch);
        failure(() -> coordinator.beginBatch(BANK, snapshot.toBuilder().setRulesVersion("migration-v2").build()), Status.Code.FAILED_PRECONDITION);
        failure(() -> coordinator.beginBatch(OTHER_BANK, snapshot), Status.Code.ALREADY_EXISTS);
        failure(() -> coordinator.beginBatch(BANK, snapshot.toBuilder().setIdempotencyKey("another-batch").build()), Status.Code.ALREADY_EXISTS);
        var employee = snapshot.getEmployees(0);
        failure(() -> coordinator.beginBatch(BANK, snapshot.toBuilder().setIdempotencyKey("same-source-other-login")
                .setEmployees(0, employee.toBuilder().setLoginIdentifier("another.employee")).build()), Status.Code.ALREADY_EXISTS);
        failure(() -> coordinator.beginBatch(BANK, snapshot.toBuilder().setIdempotencyKey("same-login-other-source")
                .setEmployees(0, employee.toBuilder().setSourceSubjectId("another-legacy-subject")).build()), Status.Code.ALREADY_EXISTS);
        failure(() -> coordinator.begin(BANK, employee(employee, "direct-after-reservation")), Status.Code.ALREADY_EXISTS);
        failure(() -> api.getBatch(OTHER_BANK, batch.toString()), Status.Code.NOT_FOUND);
        assertThat(count("migration_batches")).isEqualTo(1);
        assertThat(count("migration_employee_reservations")).isEqualTo(1);
        assertThat(count("messaging_outbox")).isEqualTo(1);
        deliver(reply(current(batch), company()));
        UUID child = children(batch).getFirst();
        failure(() -> api.get(OTHER_BANK, child.toString()), Status.Code.NOT_FOUND);
        assertThat(api.get(BANK, child.toString()).getState()).isEqualTo(OnboardingState.ONBOARDING_STATE_RUNNING);
        assertThat(api.get(BANK, child.toString()).getMigrationClassification()).isEmpty();
    }

    @Test void invalidOrEscalatedRulesDecisionsRemainDurableWithoutCreatingIdentityCommands() {
        var viewer = decision("Accountant");
        var regular = decision("Reqular");
        var invalid = List.of(
                viewer.toBuilder().setPolicy(viewer.getPolicy().toBuilder().addRoles("OWNER")).build(),
                viewer.toBuilder().setPolicy(viewer.getPolicy().toBuilder().addOverrides(allow("ACCOUNTS_READ", "READ"))).build(),
                regular.toBuilder().setPolicy(regular.getPolicy().toBuilder().clearOverrides()
                        .addOverrides(allow("DOCUMENTS_READ", "READ")).addOverrides(allow("DOCUMENTS_CREATE", "CREATE"))
                        .addOverrides(allow("ACCOUNTS_READ", "READ"))).build(),
                viewer.toBuilder().setRulesVersion("unapproved-v2").build(),
                viewer.toBuilder().setPolicy(viewer.getPolicy().toBuilder().setValidUntil(InputValidation.timestamp(clock.instant().plusSeconds(10)))).build(),
                viewer.toBuilder().setPolicy(viewer.getPolicy().toBuilder().setPositionDisplayName("Owner")).build());
        for (int i = 0; i < invalid.size(); i++) {
            UUID id = coordinator.begin(BANK, employee(employee("bad-" + i, "Accountant"), "bad-rules-" + i));
            var original = current(id);
            var response = reply(original, invalid.get(i));
            assertThat(messaging.accept(response)).isTrue();
            assertThat(messaging.processOne(coordinator)).isTrue();
            assertThat(current(id)).isEqualTo(original);
            assertThat(workflows.owned(BANK, id).completedStep()).isZero();
            assertThat(db.queryForObject("SELECT approved_policy IS NULL FROM onboarding.workflows WHERE id=?", Boolean.class, id)).isTrue();
            assertThat(db.queryForObject("SELECT state FROM onboarding.messaging_inbox WHERE message_id=?", String.class,
                    UUID.fromString(response.messageId()))).isEqualTo("PENDING");
        }
        assertThat(count("messaging_outbox")).isEqualTo(invalid.size());
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.messaging_outbox WHERE envelope LIKE '%AUTH_PROVISION%'", Long.class)).isZero();
    }

    @Test void tamperedEnvelopeAndAuthenticatedWrongPeerCannotAdvanceRulesStep() {
        UUID id = coordinator.begin(BANK, employee(employee("forged", "Accountant"), "forged-rules"));
        var original = current(id);
        var valid = reply(original, decision("Accountant"));
        var tampered = new ReliableMessage(valid.messageId(), valid.workflowId(), valid.commandId(), "auth", valid.target(),
                valid.operation(), valid.outcome(), valid.payload());
        assertThatThrownBy(() -> messaging.accept(tampered)).isInstanceOf(IllegalArgumentException.class);
        assertThat(count("messaging_inbox")).isZero();
        // Authenticate using the wrong peer's actual key. The coordinator must
        // enforce the expected peer even after envelope authentication succeeds.
        var forAuth = new ReliableMessage(original.messageId(), original.workflowId(), original.commandId(), "onboarding", "auth",
                original.operation(), original.outcome(), original.payload());
        var forged = peer("auth").createResponse(forAuth, ReliableMessages.newId(), MessageResult.success(decision("Accountant").toByteArray()));
        assertThat(messaging.accept(forged)).isTrue();
        assertThat(messaging.processOne(coordinator)).isTrue();
        assertThat(current(id)).isEqualTo(original);
        assertThat(workflows.owned(BANK, id).completedStep()).isZero();
        assertThat(count("messaging_outbox")).isEqualTo(1);
        assertThat(db.queryForObject("SELECT state FROM onboarding.messaging_inbox", String.class)).isEqualTo("PENDING");
    }

    @Test void redrivePreservesCommandIdentityCiphertextAndIgnoresCompletedLateReplies() {
        UUID id = coordinator.begin(BANK, employee(employee("redrive", "Accountant"), "redrive-employee"));
        var rules = current(id);
        markPublished(rules);
        coordinator.redrivePendingCommands();
        assertThat(current(id)).isEqualTo(rules);
        assertThat(outboxState(rules)).isEqualTo("PENDING");
        assertThat(count("messaging_outbox")).isEqualTo(1);
        var rulesReply = reply(rules, decision("Accountant"));
        deliver(rulesReply);
        var company = current(id);
        assertThat(company.commandId()).isNotEqualTo(rules.commandId());
        markPublished(rules); markPublished(company);
        coordinator.redrivePendingCommands();
        assertThat(outboxState(rules)).isEqualTo("PUBLISHED");
        assertThat(outboxState(company)).isEqualTo("PENDING");
        assertThat(current(id)).isEqualTo(company);
        assertThat(messaging.accept(rulesReply)).isFalse();
        // A restarted peer may send a new reply envelope for an already applied
        // command. Its old command identity must still prevent an extra next step.
        deliver(reply(rules, decision("Accountant")));
        assertThat(current(id)).isEqualTo(company);
        assertThat(count("messaging_outbox")).isEqualTo(2);
        assertThat(workflows.owned(BANK, id).completedStep()).isZero();
        UUID batch = coordinator.beginBatch(BANK, snapshot("redrive-batch", "Owner"));
        var batchCommand = current(batch);
        markPublished(batchCommand);
        coordinator.redrivePendingCommands();
        assertThat(current(batch)).isEqualTo(batchCommand);
        assertThat(outboxState(batchCommand)).isEqualTo("PENDING");
        assertThat(count("messaging_outbox")).isEqualTo(3);
    }

    MessagingProperties properties(String service) {
        var value = new MessagingProperties(); value.setService(service); value.setSchema("onboarding");
        value.setKeys(service.equals("onboarding") ? keys : Map.of(service, keys.get(service)));
        value.setRetryDelay(Duration.ofHours(1)); value.setMaxRetryDelay(Duration.ofHours(1));
        return value;
    }
    ReliableMessages peer(String service) { return new ReliableMessages(properties(service)); }
    ReliableMessage reply(ReliableMessage command, MessageLite response) {
        return peer(command.target()).createResponse(command, ReliableMessages.newId(), MessageResult.success(response.toByteArray()));
    }
    void deliver(ReliableMessage reply) {
        assertThat(messaging.accept(reply)).isTrue();
        assertThat(messaging.processOne(coordinator)).isTrue();
        assertThat(db.queryForObject("SELECT state FROM onboarding.messaging_inbox WHERE message_id=?", String.class,
                UUID.fromString(reply.messageId()))).isEqualTo("COMPLETED");
    }
    ReliableMessage current(UUID id) {
        return ReliableMessages.decode(db.queryForObject("SELECT o.envelope FROM onboarding.messaging_outbox o WHERE o.message_id="
                + "COALESCE((SELECT current_command_id FROM onboarding.workflows WHERE id=?),"
                + "(SELECT current_command_id FROM onboarding.migration_batches WHERE id=?))", String.class, id, id));
    }
    List<UUID> children(UUID batch) { return db.queryForList("SELECT id FROM onboarding.workflows WHERE migration_id=? ORDER BY id", UUID.class, batch); }
    byte[] snapshotBytes(UUID id) { return db.queryForObject("SELECT request FROM onboarding.migration_batches WHERE id=?", byte[].class, id); }
    long count(String table) { return db.queryForObject("SELECT count(*) FROM onboarding." + table, Long.class); }
    String outboxState(ReliableMessage command) { return db.queryForObject("SELECT state FROM onboarding.messaging_outbox WHERE message_id=?", String.class, UUID.fromString(command.messageId())); }
    void markPublished(ReliableMessage message) { db.update("UPDATE onboarding.messaging_outbox SET state='PUBLISHED',published_at=clock_timestamp()-interval '61 seconds' WHERE message_id=?", UUID.fromString(message.messageId())); }
    void makeInboxDue() { db.update("UPDATE onboarding.messaging_inbox SET available_at=clock_timestamp()-interval '1 second' WHERE state='PENDING'"); }
    void rejectOutbox() { db.execute("ALTER TABLE onboarding.messaging_outbox ADD CONSTRAINT migration_test_reject_outbox CHECK (false) NOT VALID"); }
    void allowOutbox() { db.execute("ALTER TABLE onboarding.messaging_outbox DROP CONSTRAINT migration_test_reject_outbox"); }
    static UUID uuid(int value) { return UUID.fromString("01900000-0000-7000-8000-" + String.format("%012x", value)); }
    static void failure(Runnable action, Status.Code expected) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(StatusRuntimeException.class,
                exception -> assertThat(exception.getStatus().getCode()).isEqualTo(expected));
    }
    BeginCompanyMigrationRequest snapshot(String key, String... roles) {
        var value = BeginCompanyMigrationRequest.newBuilder().setIdempotencyKey(key).setSourceSystem("LEGACY_DBO")
                .setRulesVersion(VERSION).setCompanyDetails(details());
        for (int i = 0; i < roles.length; i++) value.addEmployees(employee("selected-" + i, roles[i]));
        return value.build();
    }
    MigrationEmployee employee(String suffix, String role) {
        return MigrationEmployee.newBuilder().setSourceSubjectId("old-employee-" + suffix).setLoginIdentifier("staff." + suffix)
                .setPersonal(PersonalData.newBuilder().setFirstName("Ірина").setLastName("Коваленко").setEmail("staff." + suffix + "@example.test"))
                .addLegacyRoles(role).addLegacyPermissions("LEGACY_ACCOUNTS_ADMIN").addLegacyPermissions("LEGACY_PAYMENTS_APPROVE").build();
    }
    BeginOnboardingRequest employee(MigrationEmployee source, String key) {
        return BeginOnboardingRequest.newBuilder().setIdempotencyKey(key).setSourceSystem("LEGACY_DBO").setRulesVersion(VERSION)
                .setLegalEntityId(COMPANY.toString()).setSourceSubjectId(source.getSourceSubjectId()).setLoginIdentifier(source.getLoginIdentifier())
                .setPersonal(source.getPersonal()).addAllLegacyRoles(source.getLegacyRolesList()).addAllLegacyPermissions(source.getLegacyPermissionsList()).build();
    }
    ClientDetails details() {
        return ClientDetails.newBuilder().setKind(ClientKind.CLIENT_KIND_LIMITED_LIABILITY).setLegalName("Компанія1").setResident(true)
                .setIdentifier(BusinessIdentifier.newBuilder().setCountryCode("UA").setScheme(IdentifierScheme.IDENTIFIER_SCHEME_EDRPOU).setValue("12345678"))
                .setBankReference(BankClientReference.newBuilder().setProviderCode("BANK_CORE").setBankClientId("company-one")).build();
    }
    CorporateClient company() { return CorporateClient.newBuilder().setClientId(COMPANY.toString()).setDetails(details()).setState(ClientState.CLIENT_STATE_ACTIVE).setRevision(1).build(); }
    IssueActivationGrantResponse activation(int seed) {
        byte[] secret = new byte[32]; java.util.Arrays.fill(secret, (byte)(seed + 1));
        return IssueActivationGrantResponse.newBuilder().setActivationSecret(Base64.getUrlEncoder().withoutPadding().encodeToString(secret))
                .setExpiresAt(InputValidation.timestamp(clock.instant().plusSeconds(600))).build();
    }
    PermissionRule allow(String feature, String action) { return PermissionRule.newBuilder().setFeatureCode(feature).setAction(action).setEffect(PermissionEffect.PERMISSION_EFFECT_ALLOW).build(); }
    EvaluateMigrationResponse decision(String legacyRole) {
        String classification = switch (legacyRole) { case "Owner" -> "OWNER"; case "Reqular" -> "REGULAR"; case "Legal" -> "LEGAL"; default -> "VIEWER"; };
        var policy = MembershipPolicy.newBuilder().setPositionDisplayName(switch (classification) { case "OWNER" -> "Owner"; case "REGULAR" -> "Regular"; case "LEGAL" -> "Legal"; default -> "Viewer"; });
        if (classification.equals("OWNER")) {
            for (String feature : List.of("CORPORATE_DETAILS_READ", "ACCOUNTS_READ", "PAYMENTS_READ", "DOCUMENTS_READ", "SIGNATURE_MATRIX_READ")) policy.addOverrides(allow(feature, "READ"));
            for (String feature : List.of("PAYMENTS_CREATE", "DOCUMENTS_CREATE")) policy.addOverrides(allow(feature, "CREATE"));
            policy.addOverrides(allow("PAYMENTS_UPDATE", "UPDATE")).addOverrides(allow("PAYMENTS_APPROVE", "APPROVE"));
            for (String feature : List.of("ACCESS_MANAGE", "SIGNATURE_GROUPS_MANAGE", "SIGNATURE_GROUP_MEMBERS_MANAGE", "SIGNATURE_ORDER_MANAGE", "SIGNATURE_APPROVAL_RULES_MANAGE", "SIGNATURE_OTP_MANAGE")) policy.addOverrides(allow(feature, "MANAGE"));
        } else if (!classification.equals("VIEWER")) policy.addOverrides(allow("DOCUMENTS_READ", "READ")).addOverrides(allow("DOCUMENTS_CREATE", "CREATE")).addOverrides(allow("ACCESS_MANAGE", "MANAGE"));
        return EvaluateMigrationResponse.newBuilder().setRulesVersion(VERSION).setClassification(classification).setPolicy(policy).build();
    }
}
