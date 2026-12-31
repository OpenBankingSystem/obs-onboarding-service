package ua.obs.onboarding.opening;

import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import ua.obs.onboarding.opening.OpeningModels.*;
import ua.obs.onboarding.opening.OpeningProvider.*;

@Service
public class OpeningService {
    private final OpeningStore store;
    private final OpeningCrypto crypto;
    private final OpeningProperties properties;
    private final ObjectProvider<OpeningProvider> providers;
    public OpeningService(OpeningStore store,OpeningCrypto crypto,OpeningProperties properties,ObjectProvider<OpeningProvider> providers) {
        this.store=store; this.crypto=crypto; this.properties=properties; this.providers=providers;
    }
    private OpeningProvider provider() {
        OpeningProvider provider=providers.getIfAvailable();
        if(!properties.enabled()||!crypto.configured()||provider==null||!provider.configured())
            throw new OpeningException(HttpStatus.SERVICE_UNAVAILABLE,"BANK_INTEGRATION_UNAVAILABLE");
        return provider;
    }
    public Catalog catalog() {
        OpeningProvider provider=providers.getIfAvailable();
        if(!properties.enabled()||!crypto.configured()||provider==null||!provider.configured())
            return new Catalog(List.of(),List.of(),false,properties.maximumDocumentBytes(),properties.otpMaximumAttempts(),(int)properties.otpLifetime().toSeconds(),null,List.of());
        Catalog bank=provider.catalog();
        OpeningException.require(bank!=null&&bank.tariffs()!=null&&!bank.tariffs().isEmpty()&&bank.tariffs().size()<=100&&bank.currencies()!=null&&!bank.currencies().isEmpty()
            &&bank.consentVersion()!=null&&bank.consentVersion().matches("[A-Za-z0-9._:-]{1,64}")&&bank.requiredDocumentTypes()!=null&&bank.requiredDocumentTypes().size()<=20,"INVALID_BANK_CATALOG");
        bank.tariffs().forEach(t->{ OpeningException.require(t!=null&&t.id()!=null&&t.id().matches("[A-Za-z0-9_-]{1,64}"),"INVALID_BANK_CATALOG"); OpeningRules.text(t.name(),200,"INVALID_BANK_CATALOG"); });
        OpeningException.require(bank.currencies().stream().allMatch(c->c!=null&&c.matches("[A-Z]{3}")),"INVALID_BANK_CATALOG");
        return new Catalog(List.copyOf(bank.tariffs()),List.copyOf(bank.currencies()),true,properties.maximumDocumentBytes(),properties.otpMaximumAttempts(),(int)properties.otpLifetime().toSeconds(),bank.consentVersion(),List.copyOf(bank.requiredDocumentTypes()));
    }
    public SessionResponse start(StartSession input,String key,String clientIp) {
        key(key); OpeningException.require(input!=null,"SESSION_INPUT_REQUIRED"); OpeningRules.phone(input.phone());
        OpeningException.require(input.edrpou()!=null&&input.edrpou().matches("[0-9]{8}"),"INVALID_EDRPOU"); provider();
        OpeningStore.Issued issued=store.createSession(input,key,clientIp);
        var reserved=store.reserve(issued.token(),0,"send-otp:"+key,Operation.SEND_OTP,null);
        var completion=execute(issued.token(),reserved);
        return new SessionResponse(issued.token(),issued.expiresAt(),completion.application());
    }
    public SessionResponse verify(String token,VerifySession input,String key) {
        key(key); OpeningException.require(input!=null&&input.code()!=null&&input.code().matches("[0-9]{6}"),"INVALID_OTP_FORMAT"); provider();
        var completion=execute(token,store.reserve(token,input.revision(),key,Operation.VERIFY_OTP,input.code()));
        return new SessionResponse(completion.token(),completion.expiresAt(),completion.application());
    }
    public ApplicationView get(String token) { return store.view(store.auth(token,true)); }
    public ApplicationView selection(String token,ChangeSelection input,String key) {
        key(key); store.auth(token,true); OpeningException.require(input!=null,"SELECTION_REQUIRED"); Catalog catalog=catalog();
        OpeningException.require(catalog.integrationConfigured()&&catalog.tariffs().stream().anyMatch(t->t.id().equals(input.tariff())),"INVALID_TARIFF");
        OpeningException.require(input.currencies()!=null&&!input.currencies().isEmpty()&&input.currencies().size()<=10&&new HashSet<>(input.currencies()).size()==input.currencies().size()
            &&catalog.currencies().containsAll(input.currencies())&&input.currencies().contains("UAH"),"INVALID_CURRENCIES");
        OpeningException.require(input.consents()!=null&&input.consents().personalData()&&input.consents().bankSecrecy()&&input.consents().terms()
            &&catalog.consentVersion().equals(input.consents().version()),"CURRENT_CONSENTS_REQUIRED");
        return store.mutate(token,input.revision(),key,"OPENING_SELECTION_UPDATED",input,d->d.selection=new Selection(input.tariff(),List.copyOf(input.currencies()),input.consents()));
    }
    public ApplicationView questionnaire(String token,ChangeQuestionnaire input,String key) {
        key(key); store.auth(token,true); OpeningException.require(input!=null,"QUESTIONNAIRE_REQUIRED"); OpeningRules.questionnaire(input.questionnaire());
        return store.mutate(token,input.revision(),key,"OPENING_QUESTIONNAIRE_UPDATED",input,d->d.questionnaire=input.questionnaire());
    }
    public ApplicationView upload(String token,UploadDocument input,String key) {
        key(key); store.auth(token,true); OpeningException.require(input!=null&&input.contentBase64()!=null,"DOCUMENT_REQUIRED");
        OpeningException.require(input.contentBase64().length()<=(properties.maximumDocumentBytes()+2L)/3*4,"DOCUMENT_TOO_LARGE");
        byte[] decoded;
        try { decoded=Base64.getDecoder().decode(input.contentBase64()); } catch(IllegalArgumentException failure) { throw new OpeningException(HttpStatus.BAD_REQUEST,"INVALID_DOCUMENT_ENCODING"); }
        Document document=new Document(UUID.randomUUID(),input.name(),input.contentType(),input.contentBase64(),OpeningCrypto.digest(decoded),"APPLICANT");
        OpeningRules.document(document,properties.maximumDocumentBytes());
        return store.mutate(token,input.revision(),key,"OPENING_DOCUMENT_UPLOADED",input,d->{
            List<Document> documents=new ArrayList<>(d.documents.stream().filter(doc->"APPLICANT".equals(doc.source())).toList());
            OpeningException.require(documents.size()<10,"TOO_MANY_DOCUMENTS"); documents.add(document);
            OpeningException.require(documents.stream().mapToLong(doc->Base64.getDecoder().decode(doc.contentBase64()).length).sum()<=15L*1024*1024,"DOCUMENT_TOTAL_TOO_LARGE");
            d.documents=List.copyOf(documents);
        });
    }
    public Document document(String token,UUID document) {
        return store.auth(token,true).data().documents().stream().filter(d->d.id().equals(document)).findFirst()
            .orElseThrow(()->new OpeningException(HttpStatus.NOT_FOUND,"DOCUMENT_NOT_FOUND"));
    }
    public ApplicationView deleteDocument(String token,UUID document,RevisionRequest input,String key) {
        key(key); store.auth(token,true); OpeningException.require(input!=null&&document!=null,"DOCUMENT_REQUIRED");
        return store.mutate(token,input.revision(),key,"OPENING_DOCUMENT_REMOVED",List.of(document,input),draft->{
            Document existing=draft.documents.stream().filter(d->d.id().equals(document)).findFirst()
                .orElseThrow(()->new OpeningException(HttpStatus.NOT_FOUND,"DOCUMENT_NOT_FOUND"));
            if(!"APPLICANT".equals(existing.source())) throw OpeningException.conflict("BANK_DOCUMENT_IMMUTABLE");
            draft.documents=draft.documents.stream().filter(d->!d.id().equals(document)).toList();
        });
    }
    public ApplicationView operation(String token,RevisionRequest input,String key,Operation operation) {
        key(key); OpeningException.require(input!=null,"REVISION_REQUIRED"); provider();
        return execute(token,store.reserve(token,input.revision(),key,operation,null)).application();
    }
    public ApplicationView status(String token,RevisionRequest input,String key) {
        key(key); OpeningException.require(input!=null,"REVISION_REQUIRED");
        var pending=store.recover(token);
        if(pending!=null) return execute(token,pending).application();
        var auth=store.auth(token,true);
        Operation operation=switch(auth.app().state()) {
            case UNDER_REVIEW -> Operation.POLL_REVIEW; case APPROVED -> Operation.OPEN_ACCOUNTS; case OPENING -> Operation.POLL_ACCOUNTS;
            default -> null;
        };
        if(operation==null) return store.view(auth);
        return operation(token,input,key,operation);
    }
    /** Entry point for a bounded scheduler; all externally visible results remain bank-confirmed. */
    public ApplicationView advanceInBackground(UUID applicationId) {
        provider(); var reserved=store.backgroundReserve(applicationId);
        return reserved==null?null:execute(null,reserved).application();
    }
    private OpeningStore.Completion execute(String token,OpeningStore.Reserved reserved) {
        if(reserved.response()!=null) return reserved.response();
        if(TransactionSynchronizationManager.isActualTransactionActive()) throw new IllegalStateException("PROVIDER_CALL_INSIDE_TRANSACTION");
        ProviderResult result;
        try { result=provider().execute(reserved.request()); }
        catch(OpeningException failure) { throw failure; }
        catch(RuntimeException failure) { throw new OpeningException(HttpStatus.SERVICE_UNAVAILABLE,"BANK_PROVIDER_UNAVAILABLE"); }
        return store.complete(token,reserved,result);
    }
    private static void key(String key) { OpeningException.require(key!=null&&key.matches("[A-Za-z0-9._:-]{16,128}"),"IDEMPOTENCY_KEY_REQUIRED"); }
}
