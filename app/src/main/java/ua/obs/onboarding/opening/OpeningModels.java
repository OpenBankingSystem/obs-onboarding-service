package ua.obs.onboarding.opening;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

/** Public API and persisted applicant data. Sensitive records never print their contents. */
public final class OpeningModels {
    private OpeningModels() {}
    public enum State { OTP_PENDING, DRAFT, IDENTITY_PENDING, IDENTITY_VERIFIED, DOCUMENTS_READY,
        SIGNING_PENDING, SIGNED, UNDER_REVIEW, NEEDS_CORRECTION, APPROVED, OPENING, OPENED, REJECTED }
    public record Consents(boolean personalData, boolean bankSecrecy, boolean terms, String version) {}
    public record Selection(String tariff, List<String> currencies, Consents consents) {}
    public record Company(String name, String email, String phone, String registeredAddress, String actualAddress, String website) { @Override public String toString() { return "OpeningCompany[REDACTED]"; } }
    public record Director(String fullName, String taxId, LocalDate dateOfBirth, String citizenship, String position, boolean pep) { @Override public String toString() { return "OpeningDirector[REDACTED]"; } }
    public record Owner(String fullName, String taxId, String country, BigDecimal ownershipPercent, boolean pep) { @Override public String toString() { return "OpeningOwner[REDACTED]"; } }
    public record Activity(List<String> kveds, String description, List<String> countries) { @Override public String toString() { return "OpeningActivity[REDACTED]"; } }
    public record Finances(BigDecimal annualRevenue, BigDecimal monthlyTurnover, String sourceOfFunds, String purposeOfAccount) { @Override public String toString() { return "OpeningFinances[REDACTED]"; } }
    public record Questionnaire(Company company, Director director, List<Owner> founders, List<Owner> beneficiaries,
            Activity activity, Finances finances, List<String> taxResidencyCountries) {
        @Override public String toString() { return "Questionnaire[REDACTED]"; }
    }
    public record Progress(String reference, String status, String redirectUrl, Instant expiresAt) { @Override public String toString() { return "OpeningProgress[REDACTED]"; } }
    public record Document(UUID id, String name, String contentType, String contentBase64, String sha256, String source) {
        @Override public String toString() { return "OpeningDocument[id=" + id + "]"; }
    }
    public record DocumentView(UUID id, String name, String contentType, String sha256, String source, long size) { @Override public String toString() { return "OpeningDocumentView[id="+id+"]"; } }
    public record Account(String id, String iban, String currency) { @Override public String toString() { return "OpeningAccount[REDACTED]"; } }
    public record ApplicationData(String phone, String edrpou, Selection selection, Questionnaire questionnaire,
            String otpReference, Instant otpExpiresAt, int otpAttempts, boolean phoneVerified,
            Progress identity, String identityProof, List<Document> documents, Progress signing, String signingProof,
            String signedSnapshotHash, String reviewReference, String reviewProof, String openingReference,
            String corporateId, List<Account> accounts, String failureCode) {
        public ApplicationData {
            documents = documents == null ? List.of() : List.copyOf(documents);
            accounts = accounts == null ? List.of() : List.copyOf(accounts);
        }
        @Override public String toString() { return "ApplicationData[REDACTED]"; }
    }
    public record ApplicationView(UUID id, long revision, State state, String phone, String edrpou,
            Selection selection, Questionnaire questionnaire, Progress identity, Progress signing,
            List<DocumentView> documents, List<Account> accounts, @com.fasterxml.jackson.annotation.JsonIgnore String corporateId, String failureCode,
            String activeOperation, Instant updatedAt) { @Override public String toString() { return "ApplicationView[id="+id+",state="+state+"]"; } }
    public record StartSession(String phone, String edrpou) { @Override public String toString() { return "StartSession[REDACTED]"; } }
    public record Challenge(String phone, String edrpou, String reference, Instant expiresAt) {
        @Override public String toString() { return "OpeningChallenge[REDACTED]"; }
    }
    public record SessionResponse(String token, Instant expiresAt, ApplicationView application) {
        @Override public String toString() { return "SessionResponse[REDACTED]"; }
    }
    public record VerifySession(long revision, String code) { @Override public String toString() { return "VerifySession[REDACTED]"; } }
    public record ChangeSelection(long revision, String tariff, List<String> currencies, Consents consents) {}
    public record ChangeQuestionnaire(long revision, Questionnaire questionnaire) {}
    public record RevisionRequest(long revision) {}
    public record UploadDocument(long revision, String name, String contentType, String contentBase64) {
        @Override public String toString() { return "UploadDocument[REDACTED]"; }
    }
    public record Tariff(String id, String name) {}
    public record Catalog(List<Tariff> tariffs, List<String> currencies, boolean integrationConfigured,
            int maximumDocumentBytes, int otpMaximumAttempts, int otpLifetimeSeconds,
            String consentVersion, List<String> requiredDocumentTypes) {}
    public record ErrorResponse(String code, String message) {}
}
