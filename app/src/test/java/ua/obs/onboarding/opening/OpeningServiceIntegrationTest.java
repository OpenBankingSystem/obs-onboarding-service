package ua.obs.onboarding.opening;

import static org.assertj.core.api.Assertions.*;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.postgresql.PostgreSQLContainer;
import ua.obs.onboarding.audit.*;
import ua.obs.onboarding.opening.OpeningModels.*;
import ua.obs.onboarding.opening.OpeningProvider.*;

/** Actual PostgreSQL locking, encrypted persistence and receipts with a test-only bank boundary. */
class OpeningServiceIntegrationTest {
    static final PostgreSQLContainer postgres=new PostgreSQLContainer("postgres:18-alpine");
    static JdbcTemplate db;
    static JdbcClient jdbc;
    static JdbcTransactionManager transactions;
    static final String PHONE="+380501234567", EDRPOU="12345678";
    OpeningStore store;
    OpeningService service;
    FakeBank bank;
    @BeforeAll static void start() {
        postgres.start();
        var source=new DriverManagerDataSource(postgres.getJdbcUrl(),postgres.getUsername(),postgres.getPassword());
        Flyway.configure().dataSource(source).schemas("onboarding").defaultSchema("onboarding").load().migrate();
        db=new JdbcTemplate(source); jdbc=JdbcClient.create(source); transactions=new JdbcTransactionManager(source);
    }
    @AfterAll static void stop() { postgres.stop(); }
    @BeforeEach void setup() {
        db.execute("TRUNCATE onboarding.opening_applications,onboarding.opening_sessions,onboarding.opening_operations,onboarding.opening_session_receipts,onboarding.opening_phone_limits,onboarding.audit_outbox CASCADE");
        var properties=new OpeningProperties(true,Base64.getEncoder().encodeToString(new byte[32]),null,null,0,0,null,null);
        var crypto=new OpeningCrypto(properties);
        var audit=new AuditTrail(new AuditEventFactory("obs-onboarding-service"),new ua.obs.messaging.AuditOutboxStore(db.getDataSource(),transactions,"onboarding"));
        store=new OpeningStore(jdbc,transactions,crypto,properties,audit,Clock.systemUTC(), new OpeningSmsLimits(1000, 1000, 1000, 1000)); bank=new FakeBank();
        var beans=new StaticListableBeanFactory(); beans.addBean("bank",bank);
        service=new OpeningService(store,crypto,properties,beans.getBeanProvider(OpeningProvider.class));
    }
    @Test void candidateIsRedactedAndRotatedOnlyAfterVerifiedOtpAndReplayCannotStealVerifiedSession() {
        var candidate=service.start(new StartSession(PHONE,EDRPOU),key(), "198.51.100.7");
        assertThat(candidate.application().state()).isEqualTo(State.OTP_PENDING);
        assertThat(candidate.application().questionnaire()).isNull();
        assertThatThrownBy(()->service.get(candidate.token())).isInstanceOf(OpeningException.class).hasMessage("APPLICANT_SESSION_REQUIRED");
        var verified=service.verify(candidate.token(),new VerifySession(candidate.application().revision(),"123456"),key());
        assertThat(verified.token()).isNotEqualTo(candidate.token());
        assertThat(verified.application().id()).isNotEqualTo(candidate.application().id());
        assertThat(service.get(verified.token()).state()).isEqualTo(State.DRAFT);
        assertThatThrownBy(()->service.get(candidate.token())).hasMessage("APPLICANT_SESSION_REQUIRED");
        byte[] payload=db.queryForObject("SELECT encrypted_payload FROM onboarding.opening_applications",byte[].class);
        assertThat(new String(payload,StandardCharsets.ISO_8859_1)).doesNotContain(PHONE,EDRPOU,verified.token());
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.audit_outbox",Integer.class)).isGreaterThan(0);
    }
    @Test void sameSessionStartKeyReturnsSameCandidateButStopsReplayingAfterOtpSuccess() {
        String key=key(); var input=new StartSession(PHONE,EDRPOU);
        var one=service.start(input,key,"198.51.100.7"); var two=service.start(input,key,"198.51.100.7");
        assertThat(two).isEqualTo(one); assertThat(bank.otpSends).isEqualTo(1);
        service.verify(one.token(),new VerifySession(one.application().revision(),"123456"),key());
        assertThatThrownBy(()->service.start(input,key,"198.51.100.7")).hasMessage("SESSION_CHALLENGE_FINISHED");
    }
    @Test void durableReceiptsRejectChangedPayloadAndSessionOwnerCannotReadAnotherApplication() {
        var verified=verified(PHONE,EDRPOU); String key=key();
        var input=new ChangeSelection(verified.application().revision(),"STANDARD",List.of("UAH"),consents());
        var one=service.selection(verified.token(),input,key);
        assertThat(service.selection(verified.token(),input,key)).isEqualTo(one);
        assertThatThrownBy(()->service.selection(verified.token(),new ChangeSelection(input.revision(),"STANDARD",List.of("UAH","EUR"),consents()),key)).hasMessage("IDEMPOTENCY_CONFLICT");
        var other=verified("+380671111111","87654321");
        assertThat(service.get(other.token()).id()).isNotEqualTo(one.id());
        assertThat(service.get(other.token()).selection()).isNull();
    }
    @Test void attemptsPersistAcrossWrongCodesAndNewCandidatesCannotResetLockout() {
        bank.invalidOtp=true; var candidate=service.start(new StartSession(PHONE,EDRPOU),key(), "198.51.100.7");
        long revision=candidate.application().revision();
        for(int i=0;i<5;i++) {
            var failure=service.verify(candidate.token(),new VerifySession(revision,"000000"),key());
            assertThat(failure.token()).isNull(); assertThat(failure.application().failureCode()).isEqualTo("INVALID_OTP");
            revision=failure.application().revision();
        }
        final long sixth=revision;
        assertThatThrownBy(()->service.verify(candidate.token(),new VerifySession(sixth,"000000"),key())).hasMessage("OTP_LOCKED");
        assertThatThrownBy(()->service.start(new StartSession(PHONE,EDRPOU),key(), "198.51.100.7")).hasMessage("OTP_LOCKED");
    }
    @Test void freshOtpResumesPendingRequestWithoutChangingItsRevisionOrProviderIdempotencyKey() {
        var verified=prepared(); bank.failIdentity=true;
        assertThatThrownBy(()->service.operation(verified.token(),new RevisionRequest(service.get(verified.token()).revision()),key(),Operation.START_IDENTITY)).hasMessage("BANK_PROVIDER_UNAVAILABLE");
        var pending=service.get(verified.token()); var original=bank.lastRequest;
        var fresh=verified(PHONE,EDRPOU);
        assertThat(fresh.application().id()).isEqualTo(pending.id()); assertThat(fresh.application().revision()).isEqualTo(pending.revision());
        bank.failIdentity=false;
        var resumed=service.status(fresh.token(),new RevisionRequest(pending.revision()),key());
        assertThat(resumed.state()).isEqualTo(State.IDENTITY_VERIFIED);
        assertThat(bank.lastRequest.requestId()).isEqualTo(original.requestId());
        assertThat(bank.lastRequest.idempotencyKey()).isEqualTo(original.idempotencyKey());
        assertThat(resumed.activeOperation()).isNull();
    }
    @Test void backgroundReviewAndProvisioningFinishWithoutApplicantBrowserAndTerminalResultIsFrozen() {
        var session=prepared(); String token=session.token();
        command(token,Operation.START_IDENTITY); command(token,Operation.GENERATE_DOCUMENTS);
        command(token,Operation.START_SIGNING); command(token,Operation.SUBMIT_REVIEW);
        UUID id=service.get(token).id();
        assertThat(service.get(token).state()).isEqualTo(State.UNDER_REVIEW);
        db.update("UPDATE onboarding.opening_sessions SET expires_at=clock_timestamp()-interval '1 second'");
        assertThat(service.advanceInBackground(id).state()).isEqualTo(State.APPROVED);
        var opened=service.advanceInBackground(id);
        assertThat(opened.state()).isEqualTo(State.OPENED); assertThat(opened.accounts()).hasSize(1);
        assertThat(service.advanceInBackground(id)).isNull(); assertThat(store.recoverableApplications(10)).isEmpty();
        var resumed=verified(PHONE,EDRPOU);
        assertThat(resumed.application().state()).isEqualTo(State.OPENED);
        assertThatThrownBy(()->service.questionnaire(resumed.token(),new ChangeQuestionnaire(resumed.application().revision(),questionnaire()),key())).hasMessage("APPLICATION_NOT_EDITABLE");
    }
    @Test void unconfiguredBoundaryReturnsNoSyntheticOtpOrApplication() {
        bank.configured=false;
        assertThat(service.catalog().integrationConfigured()).isFalse();
        assertThatThrownBy(()->service.start(new StartSession(PHONE,EDRPOU),key(), "198.51.100.7")).hasMessage("BANK_INTEGRATION_UNAVAILABLE");
        assertThat(db.queryForObject("SELECT count(*) FROM onboarding.opening_applications",Integer.class)).isZero();
    }
    @Test void applicantCanRemoveWrongPdfIdempotentlyWhileBankAndSignedDocumentsStayImmutable() {
        var session=prepared(); String token=session.token();
        String pdf=Base64.getEncoder().encodeToString("%PDF-1.7\nApplicant document\n%%EOF".getBytes(StandardCharsets.UTF_8));
        var uploaded=service.upload(token,new UploadDocument(service.get(token).revision(),"wrong.pdf","application/pdf",pdf),key());
        UUID wrong=uploaded.documents().getFirst().id(); String removalKey=key(); RevisionRequest revision=new RevisionRequest(uploaded.revision());
        var removed=service.deleteDocument(token,wrong,revision,removalKey);
        assertThat(removed.documents()).isEmpty(); assertThat(removed.state()).isEqualTo(State.DRAFT);
        assertThat(service.deleteDocument(token,wrong,revision,removalKey)).isEqualTo(removed);
        var replacement=service.upload(token,new UploadDocument(removed.revision(),"replacement.pdf","application/pdf",pdf),key());
        UUID applicantDocument=replacement.documents().getFirst().id();
        command(token,Operation.START_IDENTITY); var generated=command(token,Operation.GENERATE_DOCUMENTS);
        UUID bankDocument=generated.documents().stream().filter(d->d.source().equals("BANK")).findFirst().orElseThrow().id();
        assertThatThrownBy(()->service.deleteDocument(token,bankDocument,new RevisionRequest(generated.revision()),key())).hasMessage("BANK_DOCUMENT_IMMUTABLE");
        var signed=command(token,Operation.START_SIGNING);
        assertThatThrownBy(()->service.deleteDocument(token,applicantDocument,new RevisionRequest(signed.revision()),key())).hasMessage("APPLICATION_NOT_EDITABLE");
        assertThat(service.get(token).documents()).hasSize(2);
    }
    private SessionResponse verified(String phone,String edrpou) {
        var candidate=service.start(new StartSession(phone,edrpou),key(), "198.51.100.7");
        return service.verify(candidate.token(),new VerifySession(candidate.application().revision(),"123456"),key());
    }
    private SessionResponse prepared() {
        var session=verified(PHONE,EDRPOU);
        var selected=service.selection(session.token(),new ChangeSelection(session.application().revision(),"STANDARD",List.of("UAH"),consents()),key());
        service.questionnaire(session.token(),new ChangeQuestionnaire(selected.revision(),questionnaire()),key()); return session;
    }
    private ApplicationView command(String token,Operation op) { return service.operation(token,new RevisionRequest(service.get(token).revision()),key(),op); }
    private static String key() { return UUID.randomUUID().toString(); }
    private static Consents consents() { return new Consents(true,true,true,"v1"); }
    static Questionnaire questionnaire() {
        return new Questionnaire(new Company("ТОВ Приклад","company@example.test",PHONE,"Київ, адреса","Київ, адреса",null),
            new Director("Керівник Компанії","1234567890",LocalDate.of(1990,1,1),"UA","Директор",false),
            List.of(new Owner("Засновник","1234567890","UA",BigDecimal.valueOf(100),false)),
            List.of(new Owner("Бенефіціар","1234567890","UA",BigDecimal.valueOf(100),false)),
            new Activity(List.of("62.01"),"Розробка програм",List.of("UA")),new Finances(BigDecimal.TEN,BigDecimal.TEN,"Виручка","Розрахунки"),List.of("UA"));
    }
    static class FakeBank implements OpeningProvider {
        boolean configured=true,invalidOtp,failIdentity; int otpSends; OperationRequest lastRequest;
        public boolean configured() { return configured; }
        public Catalog catalog() { return new Catalog(List.of(new Tariff("STANDARD","Стандарт")),List.of("UAH","EUR"),true,0,0,0,"v1",List.of("CONTRACT")); }
        public ProviderResult execute(OperationRequest q) {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse(); lastRequest=q;
            var data=q.application(); Status status=Status.COMPLETED; List<Document> documents=null; String corporate=null; List<Account> accounts=null;
            if(q.operation()==Operation.SEND_OTP) { otpSends++; status=Status.PENDING; }
            if(q.operation()==Operation.VERIFY_OTP) status=invalidOtp?Status.INVALID_OTP:Status.VERIFIED;
            if(q.operation()==Operation.START_IDENTITY) { if(failIdentity) throw new IllegalStateException("network"); status=Status.VERIFIED; }
            if(q.operation()==Operation.GENERATE_DOCUMENTS) {
                byte[] pdf="%PDF-1.7\nTest bank contract\n%%EOF".getBytes(StandardCharsets.UTF_8);
                documents=List.of(new Document(UUID.randomUUID(),"contract.pdf","application/pdf",Base64.getEncoder().encodeToString(pdf),OpeningCrypto.digest(pdf),"BANK"));
            }
            if(q.operation()==Operation.SUBMIT_REVIEW) status=Status.PENDING;
            if(q.operation()==Operation.POLL_REVIEW) status=Status.APPROVED;
            if(q.operation()==Operation.OPEN_ACCOUNTS) { corporate=UUID.randomUUID().toString(); accounts=List.of(new Account("account-1",iban(),"UAH")); }
            List<String> hashes=documents==null?data.documents().stream().map(Document::sha256).toList():documents.stream().map(Document::sha256).toList();
            var evidence=new Evidence("bank-authenticated-proof",data.phone(),data.edrpou(),data.questionnaire()==null?null:data.questionnaire().director().taxId(),hashes,Instant.now().plusSeconds(3600),"bank-client-1","activation-delivered-1");
            return new ProviderResult(q.requestId(),q.applicationId(),q.operation(),q.snapshotHash(),status,q.reference()==null?"reference-"+q.operation():q.reference(),null,evidence,documents,corporate,accounts,null);
        }
        private static String iban() { String body="123456"+"0".repeat(19); int remainder=0; for(char c:(body+"301000").toCharArray()) remainder=(remainder*10+c-'0')%97; return "UA"+String.format("%02d",98-remainder)+body; }
    }
}
