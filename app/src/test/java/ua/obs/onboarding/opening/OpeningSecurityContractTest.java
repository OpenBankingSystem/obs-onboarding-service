package ua.obs.onboarding.opening;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import ua.obs.onboarding.opening.OpeningModels.*;
import ua.obs.onboarding.opening.OpeningProvider.*;

/** Regression checks for encrypted applicant data and accidental diagnostic disclosure. */
class OpeningSecurityContractTest {
    private static final String PRIVATE_VALUE = "private-applicant-value";
    private static final String PHONE = "+380671234567";
    private static final String EDRPOU = "12345678";
    private static final String TOKEN = "t".repeat(43);
    private static final String OTP = "314159";

    @Test
    void encryptsApplicantDataWithFreshNoncesAndRoundTripsOnlyInItsOriginalContext() {
        OpeningCrypto crypto = crypto(true, encryptionKey());
        StartSession input = new StartSession(PHONE, EDRPOU);
        byte[] first = crypto.encrypt(input, "application:application-a");
        byte[] second = crypto.encrypt(input, "application:application-a");

        assertThat(crypto.configured()).isTrue();
        assertThat(first).isNotEqualTo(second);
        assertThat(new String(first, StandardCharsets.ISO_8859_1)).doesNotContain(PHONE, EDRPOU);
        assertThat(crypto.decrypt(first, "application:application-a", StartSession.class)).isEqualTo(input);
        assertIntegrityFailure(() -> crypto.decrypt(first, "application:application-b", StartSession.class));
        assertIntegrityFailure(() -> crypto.decrypt(first, "session-receipt:application-a", StartSession.class));
    }

    @Test
    void rejectsTamperedTruncatedAndWrongKeyCiphertexts() {
        OpeningCrypto crypto = crypto(true, encryptionKey());
        byte[] original = crypto.encrypt(new StartSession(PHONE, EDRPOU), "application:application-a");
        byte[] changed = original.clone();
        changed[changed.length - 1] ^= 1;

        assertIntegrityFailure(() -> crypto.decrypt(changed, "application:application-a", StartSession.class));
        assertIntegrityFailure(() -> crypto.decrypt(new byte[2], "application:application-a", StartSession.class));
        OpeningCrypto otherKey = crypto(true, encryptionKey());
        assertIntegrityFailure(() -> otherKey.decrypt(original, "application:application-a", StartSession.class));
    }

    @Test
    void failsClosedForDisabledOrMissingEncryptionConfiguration() {
        assertThat(crypto(false, encryptionKey()).configured()).isFalse();
        for (String key : List.of("", "invalid-base64", Base64.getEncoder().encodeToString(new byte[16]))) {
            OpeningCrypto crypto = crypto(true, key);
            assertThat(crypto.configured()).isFalse();
            assertThatThrownBy(() -> crypto.encrypt(new StartSession(PHONE, EDRPOU), "application:application-a"))
                    .isInstanceOf(OpeningException.class).hasMessage("OPENING_ENCRYPTION_UNCONFIGURED");
        }
    }

    @ParameterizedTest
    @MethodSource("sensitiveDiagnosticValues")
    void diagnosticRepresentationsDoNotDiscloseApplicantDataCredentialsOrDocumentNames(Object value) {
        assertThat(value.toString()).doesNotContain(PRIVATE_VALUE, PHONE, EDRPOU, TOKEN, OTP);
    }

    @Test
    void rejectsForeignAndStaleProviderRepliesBeforeTheyCanSupplySignatureProofs() {
        ApplicationData data = data();
        OperationRequest request = new OperationRequest(UUID.randomUUID(), UUID.randomUUID(), 3, Operation.START_SIGNING,
                "opening:test", "immutable-snapshot", data, null, null);
        Evidence proof = evidence(data, EDRPOU, PRIVATE_VALUE, List.of(data.documents().getFirst().sha256()));
        validate(request, result(request, request.applicationId(), request.requestId(), request.operation(), request.snapshotHash(), proof));

        List<ProviderResult> invalidReplies = List.of(
                result(request, UUID.randomUUID(), request.requestId(), request.operation(), request.snapshotHash(), proof),
                result(request, request.applicationId(), UUID.randomUUID(), request.operation(), request.snapshotHash(), proof),
                result(request, request.applicationId(), request.requestId(), Operation.GENERATE_DOCUMENTS, request.snapshotHash(), proof),
                result(request, request.applicationId(), request.requestId(), request.operation(), "changed-snapshot", proof),
                result(request, request.applicationId(), request.requestId(), request.operation(), request.snapshotHash(), evidence(data, "87654321", PRIVATE_VALUE, proof.documentHashes())),
                result(request, request.applicationId(), request.requestId(), request.operation(), request.snapshotHash(), evidence(data, EDRPOU, "foreign-director", proof.documentHashes())),
                result(request, request.applicationId(), request.requestId(), request.operation(), request.snapshotHash(), evidence(data, EDRPOU, PRIVATE_VALUE, List.of("b".repeat(64)))));
        for (ProviderResult reply : invalidReplies) {
            assertThatThrownBy(() -> validate(request, reply))
                    .isInstanceOf(OpeningException.class).hasMessage("INVALID_BANK_PROVIDER_RESPONSE");
        }
    }

    @Test
    void refusesReviewForContentThatDiffersFromTheSignedSnapshot() {
        OpeningDraft draft = new OpeningDraft(data());
        draft.signingProof = "verified-signature-proof";
        draft.signedSnapshotHash = "original-signed-snapshot";
        OperationRequest request = new OperationRequest(UUID.randomUUID(), UUID.randomUUID(), 3, Operation.SUBMIT_REVIEW,
                "opening:test", "changed-snapshot", draft.data(), null, null);
        ProviderResult reply = new ProviderResult(request.requestId(), request.applicationId(), request.operation(), request.snapshotHash(),
                Status.PENDING, "review-reference", null, null, null, null, null, null);

        assertThatThrownBy(() -> validate(request, reply))
                .isInstanceOf(OpeningException.class).hasMessage("INVALID_BANK_PROVIDER_RESPONSE");
    }

    @Test
    void refusesDocumentContentsThatDoNotMatchTheirClaimedDigest() {
        Document document = data().documents().getFirst();
        assertThat(OpeningRules.document(document, 1024)).startsWith("%PDF-".getBytes(StandardCharsets.US_ASCII));
        Document tampered = new Document(document.id(), document.name(), document.contentType(), document.contentBase64(),
                "b".repeat(64), document.source());

        assertThatThrownBy(() -> OpeningRules.document(tampered, 1024))
                .isInstanceOf(OpeningException.class).hasMessage("DOCUMENT_DIGEST_MISMATCH");
    }

    @Test
    void terminalStatesRejectAllFurtherProviderTransitions() {
        for (State state : List.of(State.OPENED, State.REJECTED)) {
            for (Operation operation : Operation.values()) {
                assertThatThrownBy(() -> OpeningRules.allowed(state, operation, data()))
                        .isInstanceOf(OpeningException.class).hasMessage("INVALID_APPLICATION_STATE");
            }
        }
    }

    private static ApplicationData data() {
        Director director = new Director(PRIVATE_VALUE, PRIVATE_VALUE, LocalDate.of(1990, 1, 1), "UA", PRIVATE_VALUE, false);
        Questionnaire questionnaire = new Questionnaire(null, director, null, null, null, null, null);
        byte[] pdf = "%PDF-1.7\nsynthetic contract\n%%EOF".getBytes(StandardCharsets.US_ASCII);
        Document document = new Document(UUID.randomUUID(), "contract.pdf", "application/pdf",
                Base64.getEncoder().encodeToString(pdf), OpeningCrypto.digest(pdf), "BANK");
        return new ApplicationData(PHONE, EDRPOU, null, questionnaire, null, null, 0, true, null, null,
                List.of(document), null, null, null, null, null, null, null, List.of(), null);
    }

    private static Evidence evidence(ApplicationData data, String edrpou, String subject, List<String> hashes) {
        return new Evidence("verified-proof", data.phone(), edrpou, subject, hashes, Instant.parse("2030-01-01T00:05:00Z"), null, null);
    }

    private static ProviderResult result(OperationRequest request, UUID application, UUID operationId, Operation operation,
            String snapshot, Evidence evidence) {
        return new ProviderResult(operationId, application, operation, snapshot, Status.COMPLETED,
                "provider-reference", null, evidence, null, null, null, null);
    }

    private static void validate(OperationRequest request, ProviderResult result) {
        OpeningRules.validate(request, result, new OpeningProperties(true, encryptionKey(), null, null, 0, 0, null, null),
                Clock.fixed(Instant.parse("2030-01-01T00:00:00Z"), ZoneOffset.UTC));
    }

    private static Stream<Object> sensitiveDiagnosticValues() {
        Company company = new Company(PRIVATE_VALUE, PRIVATE_VALUE, PHONE, PRIVATE_VALUE, PRIVATE_VALUE, PRIVATE_VALUE);
        Director director = new Director(PRIVATE_VALUE, PRIVATE_VALUE, LocalDate.of(1990, 1, 1), "UA", PRIVATE_VALUE, false);
        Owner owner = new Owner(PRIVATE_VALUE, PRIVATE_VALUE, "UA", BigDecimal.TEN, false);
        Activity activity = new Activity(List.of("62.01"), PRIVATE_VALUE, List.of("UA"));
        Finances finances = new Finances(BigDecimal.TEN, BigDecimal.ONE, PRIVATE_VALUE, PRIVATE_VALUE);
        Questionnaire questionnaire = new Questionnaire(company, director, List.of(owner), List.of(owner), activity, finances, List.of("UA"));
        Progress progress = new Progress(PRIVATE_VALUE, "PENDING", "https://provider.example/" + PRIVATE_VALUE, Instant.EPOCH);
        DocumentView document = new DocumentView(UUID.randomUUID(), PRIVATE_VALUE, "application/pdf", "a".repeat(64), "APPLICANT", 3);
        Account account = new Account(PRIVATE_VALUE, PRIVATE_VALUE, "UAH");
        ApplicationView application = new ApplicationView(UUID.randomUUID(), 3, State.DRAFT, PHONE, EDRPOU,
                null, questionnaire, progress, progress, List.of(document), List.of(account), PRIVATE_VALUE, null, null, Instant.EPOCH);
        OpeningStore.Completion completion = new OpeningStore.Completion(TOKEN, Instant.EPOCH, application);
        return Stream.of(company, director, owner, activity, finances, questionnaire, progress, document, account,
                application, new StartSession(PHONE, EDRPOU), new Challenge(PHONE, EDRPOU, PRIVATE_VALUE, Instant.EPOCH),
                new SessionResponse(TOKEN, Instant.EPOCH, application), new VerifySession(3, OTP),
                new UploadDocument(3, PRIVATE_VALUE, "application/pdf", PRIVATE_VALUE), completion,
                new OpeningStore.Reserved(UUID.randomUUID(), null, null, completion));
    }

    private static OpeningCrypto crypto(boolean enabled, String key) {
        return new OpeningCrypto(new OpeningProperties(enabled, key, null, null, 0, 0, null, null));
    }

    private static String encryptionKey() {
        byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static void assertIntegrityFailure(org.assertj.core.api.ThrowableAssert.ThrowingCallable action) {
        assertThatThrownBy(action).isInstanceOf(IllegalStateException.class).hasMessage("OPENING_PAYLOAD_INTEGRITY_FAILURE");
    }
}
