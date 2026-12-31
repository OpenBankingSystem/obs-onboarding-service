package ua.obs.onboarding.opening;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.SecureRandom;
import java.time.Clock;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.testcontainers.postgresql.PostgreSQLContainer;
import ua.obs.onboarding.audit.AuditEventFactory;
import ua.obs.messaging.AuditOutboxStore;
import ua.obs.onboarding.audit.AuditTrail;
import ua.obs.onboarding.opening.OpeningModels.*;
import ua.obs.onboarding.opening.OpeningProvider.*;

/** Real PostgreSQL tests for abuse limits, response fencing and simultaneous network retries. */
class OpeningAdversarialIntegrationTest {
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18-alpine");
    private static final String PHONE = "+380671234567";
    private static final String EDRPOU = "12345678";
    private static JdbcTemplate db;
    private static JdbcClient jdbc;
    private static JdbcTransactionManager transactions;
    private OpeningStore store;
    private OpeningService service;
    private AttackBank bank;

    @BeforeAll
    static void start() {
        POSTGRES.start();
        DriverManagerDataSource source = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(source).schemas("onboarding").defaultSchema("onboarding").load().migrate();
        db = new JdbcTemplate(source);
        jdbc = JdbcClient.create(source);
        transactions = new JdbcTransactionManager(source);
    }

    @AfterAll
    static void stop() { POSTGRES.stop(); }

    @BeforeEach
    void setup() { limits(new OpeningSmsLimits(1000, 1000, 1000, 1000)); }

    private void limits(OpeningSmsLimits sms) {
        db.execute("TRUNCATE onboarding.opening_applications,onboarding.opening_sessions,onboarding.opening_operations,onboarding.opening_session_receipts,onboarding.opening_phone_limits,onboarding.audit_outbox CASCADE");
        byte[] encryptionKey = new byte[32];
        new SecureRandom().nextBytes(encryptionKey);
        OpeningProperties properties = new OpeningProperties(true, Base64.getEncoder().encodeToString(encryptionKey), null, null, 0, 0, null, null);
        OpeningCrypto crypto = new OpeningCrypto(properties);
        AuditTrail audit = new AuditTrail(new AuditEventFactory("obs-onboarding-service"), new AuditOutboxStore(db.getDataSource(), transactions, "onboarding"));
        store = new OpeningStore(jdbc, transactions, crypto, properties, audit, Clock.systemUTC(), sms);
        bank = new AttackBank();
        StaticListableBeanFactory beans = new StaticListableBeanFactory();
        beans.addBean("bank", bank);
        service = new OpeningService(store, crypto, properties, beans.getBeanProvider(OpeningProvider.class));
    }

    @Test
    void changingIdempotencyKeysDoesNotPermitRepeatedSmsForOneCandidate() {
        SessionResponse candidate = service.start(new StartSession(PHONE, EDRPOU), key(), "198.51.100.7");
        for (int attempt = 0; attempt < 3; attempt++) {
            assertThatThrownBy(() -> store.reserve(candidate.token(), candidate.application().revision(), key(), Operation.SEND_OTP, null))
                    .isInstanceOf(OpeningException.class).hasMessage("OTP_ALREADY_SENT");
        }
        assertThat(bank.otpSends).isEqualTo(1);
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.opening_operations WHERE operation='SEND_OTP'", Integer.class)).isEqualTo(1);
    }

    @Test
    void changingCompanyAndSessionKeysDoesNotBypassPhoneSmsQuota() {
        for (String edrpou : List.of("12345678", "87654321", "11112222")) {
            service.start(new StartSession(PHONE, edrpou), key(), "198.51.100.7");
        }
        assertThatThrownBy(() -> service.start(new StartSession(PHONE, "22221111"), key(), "198.51.100.7"))
                .isInstanceOf(OpeningException.class).hasMessage("OTP_RATE_LIMITED");
        assertThat(bank.otpSends).isEqualTo(3);
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.opening_sessions", Integer.class)).isEqualTo(3);
    }

    @Test
    void oneSenderCannotReachManyPhonesAndTheBankHasATotalCap() {
        limits(new OpeningSmsLimits(2, 3, 4, 5));
        for (int i = 0; i < 2; i++) send(i, "2001:db8:1:2::" + i);
        // The rest of the same IPv6 network and other phones or companies are still the same sender.
        assertThatThrownBy(() -> send(2, "2001:db8:1:2:ffff::9")).hasMessage("SMS_SENDER_LIMITED")
                .isInstanceOfSatisfying(OpeningException.class, refused -> assertThat(refused.status().value()).isEqualTo(429));
        send(3, "198.51.100.1");
        send(4, "198.51.100.2");
        assertThatThrownBy(() -> send(5, "198.51.100.3")).hasMessage("SMS_TOTAL_LIMITED");
        assertThat(bank.otpSends).isEqualTo(4);
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.opening_applications", Integer.class)).isEqualTo(4);

        db.update("UPDATE onboarding.opening_phone_limits SET window_start = window_start - interval '1 hour'");
        send(6, "2001:db8:1:2::1");
        assertThatThrownBy(() -> send(7, "2001:db8:1:2::1")).as("three a day").hasMessage("SMS_SENDER_LIMITED");
        assertThatThrownBy(() -> send(8, "198.51.100.4")).as("five a day for everybody").hasMessage("SMS_TOTAL_LIMITED");
        // Addresses are stored only as keyed hashes.
        assertThat(db.queryForList("SELECT phone_index FROM onboarding.opening_phone_limits", String.class)).noneMatch(index -> index.contains("198.51") || index.contains("2001:"));
    }

    @Test
    void parallelRequestsFromOneSenderDoNotPassTheLimit() throws Exception {
        limits(new OpeningSmsLimits(5, 5, 1000, 1000));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 20; i++) {
                int phone = i;
                executor.submit(() -> send(phone, "198.51.100.1"));
            }
        }
        assertThat(bank.otpSends).isEqualTo(5);
    }

    @Test
    void repeatingALostRequestDoesNotCountAgain() {
        limits(new OpeningSmsLimits(1, 1, 1, 1));
        String key = key();
        StartSession input = new StartSession(PHONE, EDRPOU);
        SessionResponse first = service.start(input, key, "198.51.100.1");
        assertThat(service.start(input, key, "198.51.100.1").token()).isEqualTo(first.token());
        assertThat(bank.otpSends).isEqualTo(1);
    }

    private SessionResponse send(int number, String address) {
        return service.start(new StartSession("+38067%07d".formatted(number), "%08d".formatted(10_000_000 + number)), key(), address);
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void forgedReplyCannotAdvanceStateAndResumeReusesThePersistedRequest(Fault fault) {
        SessionResponse session = prepared();
        ApplicationView before = service.get(session.token());
        bank.fault = fault;
        assertThatThrownBy(() -> service.operation(session.token(), new RevisionRequest(before.revision()), key(), Operation.START_IDENTITY))
                .isInstanceOf(OpeningException.class).hasMessage("INVALID_BANK_PROVIDER_RESPONSE");
        ApplicationView pending = service.get(session.token());
        assertThat(pending.state()).isEqualTo(State.DRAFT);
        assertThat(pending.activeOperation()).isEqualTo("START_IDENTITY");
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.opening_operations WHERE operation='START_IDENTITY' AND completed_at IS NULL", Integer.class)).isEqualTo(1);
        OperationRequest original = List.copyOf(bank.requests).getLast();

        bank.fault = null;
        ApplicationView resumed = service.status(session.token(), new RevisionRequest(pending.revision()), key());
        assertThat(resumed.state()).isEqualTo(State.IDENTITY_VERIFIED);
        assertThat(resumed.activeOperation()).isNull();
        assertThat(List.copyOf(bank.requests).getLast()).isEqualTo(original);
    }

    @Test
    void supersededProviderReservationCannotCommitOverTheCurrentOperation() {
        SessionResponse session = prepared();
        OpeningStore.Reserved old = store.reserve(session.token(), service.get(session.token()).revision(), key(), Operation.START_IDENTITY, null);
        // Simulate an explicit operator fencing the old reservation before creating a replacement.
        db.update("UPDATE onboarding.opening_applications SET active_operation=NULL,revision=revision+1 WHERE id=?", session.application().id());
        OpeningStore.Reserved current = store.reserve(session.token(), service.get(session.token()).revision(), key(), Operation.START_IDENTITY, null);
        ApplicationView beforeStaleReply = service.get(session.token());

        assertThatThrownBy(() -> store.complete(session.token(), old, bank.execute(old.request())))
                .isInstanceOf(OpeningException.class).hasMessage("STALE_PROVIDER_RESULT");
        assertThat(service.get(session.token())).isEqualTo(beforeStaleReply);
        assertThat(store.complete(session.token(), current, bank.execute(current.request())).application().state())
                .isEqualTo(State.IDENTITY_VERIFIED);
    }

    @Test
    void parallelRetriesUseOneImmutableProviderCommandAndOneCommittedReceipt() throws Exception {
        SessionResponse session = prepared();
        RevisionRequest input = new RevisionRequest(service.get(session.token()).revision());
        String key = key();
        bank.entered = new CountDownLatch(2);
        bank.release = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> service.operation(session.token(), input, key, Operation.START_IDENTITY));
            var second = executor.submit(() -> service.operation(session.token(), input, key, Operation.START_IDENTITY));
            try {
                assertThat(bank.entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> service.operation(session.token(), input, key(), Operation.START_IDENTITY))
                        .isInstanceOf(OpeningException.class).hasMessage("REVISION_CONFLICT");
                assertThat(db.queryForObject("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND state='idle in transaction'", Integer.class)).isZero();
            } finally {
                bank.release.countDown();
            }
            ApplicationView one = first.get(5, TimeUnit.SECONDS);
            ApplicationView two = second.get(5, TimeUnit.SECONDS);
            assertThat(two).isEqualTo(one);
            assertThat(one.state()).isEqualTo(State.IDENTITY_VERIFIED);
        }
        List<OperationRequest> calls = bank.requests.stream().filter(request -> request.operation() == Operation.START_IDENTITY).toList();
        assertThat(calls).hasSize(2);
        assertThat(calls.getLast()).isEqualTo(calls.getFirst());
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.opening_operations WHERE operation='START_IDENTITY' AND completed_at IS NOT NULL", Integer.class)).isEqualTo(1);
    }

    private SessionResponse prepared() {
        SessionResponse candidate = service.start(new StartSession(PHONE, EDRPOU), key(), "198.51.100.7");
        SessionResponse verified = service.verify(candidate.token(), new VerifySession(candidate.application().revision(), "123456"), key());
        ApplicationView selected = service.selection(verified.token(), new ChangeSelection(verified.application().revision(), "STANDARD", List.of("UAH"),
                new Consents(true, true, true, "v1")), key());
        service.questionnaire(verified.token(), new ChangeQuestionnaire(selected.revision(), OpeningServiceIntegrationTest.questionnaire()), key());
        return verified;
    }

    private static String key() { return UUID.randomUUID().toString(); }

    enum Fault { FOREIGN_APPLICATION, FOREIGN_REQUEST, STALE_SNAPSHOT, FOREIGN_SUBJECT }

    private static final class AttackBank extends OpeningServiceIntegrationTest.FakeBank {
        private final ConcurrentLinkedQueue<OperationRequest> requests = new ConcurrentLinkedQueue<>();
        private Fault fault;
        private CountDownLatch entered;
        private CountDownLatch release;

        @Override public ProviderResult execute(OperationRequest request) {
            requests.add(request);
            if (request.operation() == Operation.START_IDENTITY && entered != null) {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("TEST_PROVIDER_WAIT_TIMEOUT");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("TEST_PROVIDER_INTERRUPTED");
                }
            }
            ProviderResult valid = super.execute(request);
            if (request.operation() != Operation.START_IDENTITY || fault == null) return valid;
            Evidence evidence = valid.evidence();
            if (fault == Fault.FOREIGN_SUBJECT) evidence = new Evidence(evidence.proof(), evidence.phone(), evidence.edrpou(),
                    "9999999999", evidence.documentHashes(), evidence.expiresAt(), evidence.bankClientReference(), evidence.activationReference());
            return new ProviderResult(fault == Fault.FOREIGN_REQUEST ? UUID.randomUUID() : valid.requestId(),
                    fault == Fault.FOREIGN_APPLICATION ? UUID.randomUUID() : valid.applicationId(), valid.operation(),
                    fault == Fault.STALE_SNAPSHOT ? "different-snapshot" : valid.snapshotHash(), valid.status(), valid.reference(),
                    valid.redirectUrl(), evidence, valid.documents(), valid.corporateId(), valid.accounts(), valid.reasonCode());
        }
    }
}
