package ua.obs.onboarding.opening;

import java.time.Instant;
import java.util.List;
import ua.obs.onboarding.opening.OpeningModels.*;

/** Transaction-local builder. It is never exposed to JSON serialization. */
final class OpeningDraft {
    String phone, edrpou, otpReference, identityProof, signingProof, signedSnapshotHash, reviewReference,
        reviewProof, openingReference, corporateId, failureCode;
    Instant otpExpiresAt;
    int otpAttempts;
    boolean phoneVerified;
    Selection selection;
    Questionnaire questionnaire;
    Progress identity, signing;
    List<Document> documents;
    List<Account> accounts;
    OpeningDraft(ApplicationData d) {
        phone=d.phone(); edrpou=d.edrpou(); selection=d.selection(); questionnaire=d.questionnaire();
        otpReference=d.otpReference(); otpExpiresAt=d.otpExpiresAt(); otpAttempts=d.otpAttempts(); phoneVerified=d.phoneVerified();
        identity=d.identity(); identityProof=d.identityProof(); documents=d.documents(); signing=d.signing(); signingProof=d.signingProof();
        signedSnapshotHash=d.signedSnapshotHash(); reviewReference=d.reviewReference(); reviewProof=d.reviewProof();
        openingReference=d.openingReference(); corporateId=d.corporateId(); accounts=d.accounts(); failureCode=d.failureCode();
    }
    ApplicationData data() { return new ApplicationData(phone,edrpou,selection,questionnaire,otpReference,otpExpiresAt,
            otpAttempts,phoneVerified,identity,identityProof,documents,signing,signingProof,signedSnapshotHash,
            reviewReference,reviewProof,openingReference,corporateId,accounts,failureCode); }
    void invalidate() { identity=null; identityProof=null; signing=null; signingProof=null; signedSnapshotHash=null;
        documents=documents.stream().filter(d -> d.source().equals("APPLICANT")).toList(); reviewReference=null; reviewProof=null; failureCode=null; }
}
