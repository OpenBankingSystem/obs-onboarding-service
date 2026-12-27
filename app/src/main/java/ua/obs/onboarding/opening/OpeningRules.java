package ua.obs.onboarding.opening;

import java.math.BigDecimal;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import org.springframework.http.HttpStatus;
import ua.obs.onboarding.opening.OpeningModels.*;
import ua.obs.onboarding.opening.OpeningProvider.*;

/** Server-owned state and evidence checks; applicant requests never carry KYC, review or account outcomes. */
final class OpeningRules {
    private OpeningRules() {}
    private record Snapshot(String phone,String edrpou,Selection selection,Questionnaire questionnaire,String identityProof,List<String> documents) {}
    static String snapshot(OpeningCrypto crypto,ApplicationData data) {
        return crypto.fingerprint(new Snapshot(data.phone(),data.edrpou(),data.selection(),data.questionnaire(),
            data.identityProof()==null?null:OpeningCrypto.digest(data.identityProof().getBytes(StandardCharsets.UTF_8)),
            data.documents().stream().map(d->d.id()+":"+d.sha256()).sorted().toList()));
    }
    static void allowed(State state,Operation op,ApplicationData d) {
        allowed(state,op,d,Clock.systemUTC());
    }
    static void allowed(State state,Operation op,ApplicationData d,Clock clock) {
        boolean allowed=switch(op) {
            case START_IDENTITY -> state==State.DRAFT;
            case POLL_IDENTITY -> state==State.IDENTITY_PENDING;
            case GENERATE_DOCUMENTS -> state==State.IDENTITY_VERIFIED;
            case START_SIGNING -> state==State.DOCUMENTS_READY;
            case POLL_SIGNING -> state==State.SIGNING_PENDING;
            case SUBMIT_REVIEW -> state==State.SIGNED;
            case POLL_REVIEW -> state==State.UNDER_REVIEW;
            case OPEN_ACCOUNTS -> state==State.APPROVED;
            case POLL_ACCOUNTS -> state==State.OPENING;
            default -> false;
        };
        if(!allowed) throw OpeningException.conflict("INVALID_APPLICATION_STATE");
        if(op==Operation.START_IDENTITY) {
            OpeningException.require(d.selection()!=null&&d.questionnaire()!=null,"APPLICATION_INCOMPLETE");
            questionnaire(d.questionnaire());
        }
        if(op==Operation.START_SIGNING) OpeningException.require(d.documents().stream().anyMatch(doc->doc.source().equals("BANK")),"BANK_DOCUMENTS_REQUIRED");
        if(op==Operation.GENERATE_DOCUMENTS||op==Operation.START_SIGNING)
            OpeningException.require(d.identity()!=null&&d.identity().expiresAt()!=null&&d.identity().expiresAt().isAfter(clock.instant()),"IDENTITY_EXPIRED");
        if(op==Operation.SUBMIT_REVIEW || op==Operation.OPEN_ACCOUNTS || op==Operation.POLL_REVIEW || op==Operation.POLL_ACCOUNTS)
            OpeningException.require(d.signingProof()!=null&&d.signedSnapshotHash()!=null,"VALID_SIGNATURE_REQUIRED");
    }
    static void validate(OperationRequest request,ProviderResult r,OpeningProperties p,Clock clock) {
        provider(r!=null&&Objects.equals(r.requestId(),request.requestId())&&Objects.equals(r.applicationId(),request.applicationId())
            &&r.operation()==request.operation()&&Objects.equals(r.snapshotHash(),request.snapshotHash())&&r.status()!=null);
        if(r.status()==Status.REJECTED||r.status()==Status.NEEDS_CORRECTION) {
            provider(request.operation()!=Operation.SEND_OTP&&request.operation()!=Operation.VERIFY_OTP);
            provider(r.reasonCode()!=null&&r.reasonCode().matches("[A-Z][A-Z0-9_]{1,63}"));
            if(r.status()==Status.NEEDS_CORRECTION) provider(request.operation()==Operation.SUBMIT_REVIEW||request.operation()==Operation.POLL_REVIEW);
            proof(r); return;
        }
        switch(request.operation()) {
            case SEND_OTP -> { provider(r.status()==Status.PENDING); reference(r); }
            case VERIFY_OTP -> {
                provider(r.status()==Status.VERIFIED||r.status()==Status.INVALID_OTP);
                if(r.status()==Status.VERIFIED) { proof(r); provider(Objects.equals(r.evidence().phone(),request.application().phone())&&request.application().otpExpiresAt()!=null&&request.application().otpExpiresAt().isAfter(clock.instant())); }
            }
            case START_IDENTITY, POLL_IDENTITY -> {
                provider(r.status()==Status.PENDING||r.status()==Status.VERIFIED); reference(r);
                if(r.status()==Status.VERIFIED) {
                    proof(r); provider(Objects.equals(r.evidence().edrpou(),request.application().edrpou())
                        &&Objects.equals(r.evidence().subjectTaxId(),request.application().questionnaire().director().taxId()));
                    provider(r.evidence().expiresAt()!=null&&r.evidence().expiresAt().isAfter(clock.instant()));
                }
            }
            case GENERATE_DOCUMENTS -> {
                provider(r.status()==Status.COMPLETED&&r.documents()!=null&&!r.documents().isEmpty()&&r.documents().size()<=20); proof(r);
                var ids=new HashSet<>(request.application().documents().stream().filter(doc->"APPLICANT".equals(doc.source())).map(Document::id).toList());
                long documentBytes=request.application().documents().stream().filter(doc->"APPLICANT".equals(doc.source())).mapToLong(doc->Base64.getDecoder().decode(doc.contentBase64()).length).sum();
                for(Document document:r.documents()) {
                    provider(document!=null&&document.id()!=null&&ids.add(document.id())&&"BANK".equals(document.source()));
                    documentBytes+=document(document,p.maximumDocumentBytes()).length;
                }
                provider(documentBytes<=20L*1024*1024);
                provider(r.evidence().documentHashes()!=null&&new HashSet<>(r.evidence().documentHashes())
                    .equals(new HashSet<>(r.documents().stream().map(Document::sha256).toList())));
            }
            case START_SIGNING, POLL_SIGNING -> {
                provider(r.status()==Status.PENDING||r.status()==Status.COMPLETED); reference(r);
                if(r.status()==Status.COMPLETED) {
                    proof(r); provider(Objects.equals(r.evidence().subjectTaxId(),request.application().questionnaire().director().taxId())
                        &&Objects.equals(r.evidence().edrpou(),request.application().edrpou()));
                    provider(r.evidence().documentHashes()!=null&&new HashSet<>(r.evidence().documentHashes())
                        .equals(new HashSet<>(request.application().documents().stream().map(Document::sha256).toList())));
                }
            }
            case SUBMIT_REVIEW, POLL_REVIEW -> {
                provider(r.status()==Status.PENDING||r.status()==Status.APPROVED); reference(r);
                provider(request.snapshotHash().equals(request.application().signedSnapshotHash()));
                if(r.status()==Status.APPROVED) { proof(r); provider(Objects.equals(r.evidence().edrpou(),request.application().edrpou())); }
            }
            case OPEN_ACCOUNTS, POLL_ACCOUNTS -> {
                provider(r.status()==Status.PENDING||r.status()==Status.COMPLETED); reference(r);
                provider(request.application().reviewProof()!=null);
                if(r.status()==Status.COMPLETED) {
                    proof(r); provider(r.corporateId()!=null&&r.corporateId().matches("[A-Za-z0-9._:-]{1,128}"));
                    provider(Objects.equals(r.evidence().edrpou(),request.application().edrpou())
                        &&opaque(r.evidence().bankClientReference())&&opaque(r.evidence().activationReference()));
                    provider(r.accounts()!=null&&!r.accounts().isEmpty()&&r.accounts().size()<=10);
                    var currencies=new HashSet<String>(); var ids=new HashSet<String>(); var ibans=new HashSet<String>();
                    for(Account a:r.accounts()) { provider(a!=null&&opaque(a.id())&&ids.add(a.id())&&iban(a.iban())&&ibans.add(a.iban())&&currencies.add(a.currency())); }
                    provider(currencies.equals(new HashSet<>(request.application().selection().currencies())));
                }
            }
        }
        if(r.redirectUrl()!=null) {
            URI url;
            try { url=URI.create(r.redirectUrl()); } catch(RuntimeException failure) { throw badProvider(); }
            provider(("https".equals(url.getScheme())||"diia".equals(url.getScheme()))&&url.getUserInfo()==null&&r.redirectUrl().length()<=2048);
            if("https".equals(url.getScheme())) provider(url.getHost()!=null);
        }
        if(request.operation()==Operation.POLL_IDENTITY||request.operation()==Operation.POLL_SIGNING||request.operation()==Operation.POLL_REVIEW||request.operation()==Operation.POLL_ACCOUNTS)
            provider(Objects.equals(request.reference(),r.reference()));
    }
    static State apply(OpeningDraft d,State previous,OperationRequest request,ProviderResult r) {
        d.failureCode=null;
        if(r.status()==Status.REJECTED) { d.failureCode=r.reasonCode(); return State.REJECTED; }
        if(r.status()==Status.NEEDS_CORRECTION) { d.failureCode=r.reasonCode(); return State.NEEDS_CORRECTION; }
        switch(request.operation()) {
            case START_IDENTITY, POLL_IDENTITY -> {
                d.identity=progress(r); if(r.status()==Status.VERIFIED) { d.identityProof=r.evidence().proof(); return State.IDENTITY_VERIFIED; }
                return State.IDENTITY_PENDING;
            }
            case GENERATE_DOCUMENTS -> {
                var documents=new java.util.ArrayList<>(d.documents.stream().filter(doc->"APPLICANT".equals(doc.source())).toList()); documents.addAll(r.documents());
                d.documents=List.copyOf(documents); return State.DOCUMENTS_READY;
            }
            case START_SIGNING, POLL_SIGNING -> {
                d.signing=progress(r); if(r.status()==Status.COMPLETED) { d.signingProof=r.evidence().proof(); d.signedSnapshotHash=request.snapshotHash(); return State.SIGNED; }
                return State.SIGNING_PENDING;
            }
            case SUBMIT_REVIEW, POLL_REVIEW -> {
                d.reviewReference=r.reference(); if(r.status()==Status.APPROVED) { d.reviewProof=r.evidence().proof(); return State.APPROVED; }
                return State.UNDER_REVIEW;
            }
            case OPEN_ACCOUNTS, POLL_ACCOUNTS -> {
                d.openingReference=r.reference(); if(r.status()==Status.COMPLETED) { d.corporateId=r.corporateId(); d.accounts=List.copyOf(r.accounts()); return State.OPENED; }
                return State.OPENING;
            }
            default -> throw badProvider();
        }
    }
    private static Progress progress(ProviderResult r) { return new Progress(r.reference(),r.status().name(),r.redirectUrl(),r.evidence()==null?null:r.evidence().expiresAt()); }
    private static void reference(ProviderResult r) { provider(opaque(r.reference())); }
    private static boolean opaque(String value) { return value!=null&&value.matches("[A-Za-z0-9._:-]{1,256}"); }
    private static void proof(ProviderResult r) { provider(r.evidence()!=null&&r.evidence().proof()!=null&&!r.evidence().proof().isBlank()&&r.evidence().proof().length()<=65536); }
    private static void provider(boolean condition) { if(!condition) throw badProvider(); }
    private static OpeningException badProvider() { return new OpeningException(HttpStatus.BAD_GATEWAY,"INVALID_BANK_PROVIDER_RESPONSE"); }
    static void questionnaire(Questionnaire q) {
        OpeningException.require(q!=null&&q.company()!=null&&q.director()!=null&&q.activity()!=null&&q.finances()!=null,"QUESTIONNAIRE_REQUIRED");
        text(q.company().name(),250,"COMPANY_NAME_REQUIRED"); text(q.company().registeredAddress(),1000,"COMPANY_ADDRESS_REQUIRED");
        text(q.company().actualAddress(),1000,"COMPANY_ADDRESS_REQUIRED");
        OpeningException.require(q.company().email()!=null&&q.company().email().length()<=254&&q.company().email().matches("[^\\s@]+@[^\\s@]+\\.[^\\s@]+"),"INVALID_COMPANY_EMAIL");
        phone(q.company().phone()); text(q.director().fullName(),250,"DIRECTOR_NAME_REQUIRED");
        OpeningException.require(q.director().taxId()!=null&&q.director().taxId().matches("[0-9]{10}"),"INVALID_DIRECTOR_TAX_ID");
        OpeningException.require(q.director().dateOfBirth()!=null&&q.director().dateOfBirth().isBefore(java.time.LocalDate.now().minusYears(18)),"INVALID_DIRECTOR_BIRTH_DATE");
        country(q.director().citizenship()); text(q.director().position(),120,"DIRECTOR_POSITION_REQUIRED");
        owners(q.founders(),true); owners(q.beneficiaries(),false);
        OpeningException.require(q.activity().kveds()!=null&&!q.activity().kveds().isEmpty()&&q.activity().kveds().size()<=50
            &&q.activity().kveds().stream().allMatch(k->k!=null&&k.matches("[0-9]{2}\\.[0-9]{2}")),"INVALID_KVEDS");
        text(q.activity().description(),2000,"ACTIVITY_DESCRIPTION_REQUIRED"); countries(q.activity().countries()); countries(q.taxResidencyCountries());
        money(q.finances().annualRevenue()); money(q.finances().monthlyTurnover());
        text(q.finances().sourceOfFunds(),2000,"SOURCE_OF_FUNDS_REQUIRED"); text(q.finances().purposeOfAccount(),2000,"ACCOUNT_PURPOSE_REQUIRED");
    }
    private static void owners(List<Owner> owners,boolean total) {
        OpeningException.require(owners!=null&&!owners.isEmpty()&&owners.size()<=50,"OWNERS_REQUIRED");
        BigDecimal sum=BigDecimal.ZERO;
        for(Owner o:owners) { OpeningException.require(o!=null,"INVALID_OWNER"); text(o.fullName(),250,"OWNER_NAME_REQUIRED"); country(o.country());
            OpeningException.require(o.taxId()!=null&&o.taxId().matches("[A-Za-z0-9-]{5,30}"),"INVALID_OWNER_TAX_ID");
            OpeningException.require(o.ownershipPercent()!=null&&o.ownershipPercent().compareTo(BigDecimal.ZERO)>0&&o.ownershipPercent().compareTo(BigDecimal.valueOf(100))<=0&&o.ownershipPercent().scale()<=4,"INVALID_OWNERSHIP_PERCENT"); sum=sum.add(o.ownershipPercent()); }
        OpeningException.require(total?sum.compareTo(BigDecimal.valueOf(100))==0:sum.compareTo(BigDecimal.valueOf(100))<=0,"INVALID_OWNERSHIP_TOTAL");
    }
    static void phone(String phone) { OpeningException.require(phone!=null&&phone.matches("\\+380[0-9]{9}"),"INVALID_PHONE"); }
    static void text(String value,int maximum,String code) { OpeningException.require(value!=null&&!value.isBlank()&&value.length()<=maximum&&value.codePoints().noneMatch(Character::isISOControl),code); }
    private static void country(String country) { OpeningException.require(country!=null&&country.matches("[A-Z]{2}"),"INVALID_COUNTRY"); }
    private static void countries(List<String> countries) { OpeningException.require(countries!=null&&!countries.isEmpty()&&countries.size()<=50,"COUNTRIES_REQUIRED"); countries.forEach(OpeningRules::country); }
    private static void money(BigDecimal money) { OpeningException.require(money!=null&&money.signum()>=0&&money.precision()<=18&&money.precision()-money.scale()<=18&&money.scale()<=2,"INVALID_FINANCIAL_AMOUNT"); }
    static byte[] document(Document d,int maximum) {
        text(d.name(),200,"INVALID_DOCUMENT_NAME");
        OpeningException.require(!d.name().contains("/")&&!d.name().contains("\\"),"INVALID_DOCUMENT_NAME");
        OpeningException.require("application/pdf".equals(d.contentType()),"DOCUMENT_PDF_REQUIRED");
        byte[] data;
        try { OpeningException.require(d.contentBase64()!=null&&d.contentBase64().length()<=(maximum+2L)/3*4,"DOCUMENT_TOO_LARGE"); data=Base64.getDecoder().decode(d.contentBase64()); }
        catch(IllegalArgumentException failure) { throw new OpeningException(HttpStatus.BAD_REQUEST,"INVALID_DOCUMENT_ENCODING"); }
        OpeningException.require(data.length>5&&data.length<=maximum,"DOCUMENT_TOO_LARGE");
        OpeningException.require(data[0]=='%'&&data[1]=='P'&&data[2]=='D'&&data[3]=='F'&&data[4]=='-',"INVALID_PDF_DOCUMENT");
        OpeningException.require(OpeningCrypto.digest(data).equals(d.sha256()),"DOCUMENT_DIGEST_MISMATCH"); return data;
    }
    static boolean iban(String iban) {
        if(iban==null||!iban.matches("UA[0-9]{27}")) return false;
        String reordered=iban.substring(4)+"3010"+iban.substring(2,4); int remainder=0;
        for(int i=0;i<reordered.length();i++) remainder=(remainder*10+reordered.charAt(i)-'0')%97;
        return remainder==1;
    }
}
