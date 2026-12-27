package ua.obs.onboarding.opening;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import ua.obs.onboarding.opening.OpeningModels.*;

/** Bank integration boundary. Implementations must honor stable idempotency keys and authenticate responses.
 * The service invokes this interface only outside database transactions. There is no synthetic success fallback. */
public interface OpeningProvider {
    enum Operation { SEND_OTP, VERIFY_OTP, START_IDENTITY, POLL_IDENTITY, GENERATE_DOCUMENTS,
        START_SIGNING, POLL_SIGNING, SUBMIT_REVIEW, POLL_REVIEW, OPEN_ACCOUNTS, POLL_ACCOUNTS }
    enum Status { PENDING, VERIFIED, COMPLETED, APPROVED, NEEDS_CORRECTION, REJECTED, INVALID_OTP }
    record OperationRequest(UUID requestId, UUID applicationId, long revision, Operation operation,
            String idempotencyKey, String snapshotHash, ApplicationData application, String reference, String code) {
        @Override public String toString() { return "OpeningProviderRequest[id=" + requestId + ",operation=" + operation + "]"; }
    }
    /** Evidence binds verified identity or signature to the immutable command snapshot. */
    record Evidence(String proof, String phone, String edrpou, String subjectTaxId, List<String> documentHashes, Instant expiresAt,
            String bankClientReference, String activationReference) {
        @Override public String toString() { return "OpeningEvidence[REDACTED]"; }
    }
    record ProviderResult(UUID requestId, UUID applicationId, Operation operation, String snapshotHash,
            Status status, String reference, String redirectUrl, Evidence evidence, List<Document> documents,
            String corporateId, List<Account> accounts, String reasonCode) {
        @Override public String toString() { return "OpeningProviderResult[id=" + requestId + ",status=" + status + "]"; }
    }
    boolean configured();
    Catalog catalog();
    ProviderResult execute(OperationRequest request);
}
