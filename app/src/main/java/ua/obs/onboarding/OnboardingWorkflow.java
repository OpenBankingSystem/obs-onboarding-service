package ua.obs.onboarding;

import com.google.protobuf.InvalidProtocolBufferException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import org.springframework.stereotype.Service;
import ua.obs.onboarding.opening.OpeningException;
import ua.obs.onboarding.opening.OpeningProvider;
import ua.obs.onboarding.api.v1.*;

/** Durable saga: replay fixed per-step commands after failures or process restarts. */
@Service
final class OnboardingWorkflow {
    private final WorkflowStore store;
    private final DependencyGateway remote;
    private final ReceiptCodec receipts;
    private final UuidV7Generator ids;
    private final Clock clock;
    private final MigrationCoordinator migration;
    private final OpeningProvider messages;
    OnboardingWorkflow(WorkflowStore store,DependencyGateway remote,ReceiptCodec receipts,UuidV7Generator ids,Clock clock) {
        this(store,remote,receipts,ids,clock,(MigrationCoordinator)null,null);
    }
    @org.springframework.beans.factory.annotation.Autowired
    OnboardingWorkflow(WorkflowStore store,DependencyGateway remote,ReceiptCodec receipts,UuidV7Generator ids,Clock clock,
            org.springframework.beans.factory.ObjectProvider<MigrationCoordinator> migration,
            org.springframework.beans.factory.ObjectProvider<OpeningProvider> messages) {
        this(store,remote,receipts,ids,clock,migration.getIfAvailable(),messages.getIfAvailable());
    }
    private OnboardingWorkflow(WorkflowStore store,DependencyGateway remote,ReceiptCodec receipts,UuidV7Generator ids,Clock clock,MigrationCoordinator migration,OpeningProvider messages) {
        this.store=store;this.remote=remote;this.receipts=receipts;this.ids=ids;this.clock=clock;
        this.migration=migration;this.messages=messages;
    }
    Onboarding begin(String caller,BeginOnboardingRequest incoming) {
        caller=InputValidation.text(caller,512);
        if(migration!=null)return response(store.owned(caller,migration.begin(caller,incoming)));
        var request=InputValidation.request(incoming,clock);
        var row=store.create(caller,request.getIdempotencyKey(),fingerprint(request),request);
        return run(caller,row.id());
    }
    Onboarding resume(String caller,String id) {
        caller=InputValidation.text(caller,512);
        UUID workflow=InputValidation.identifier(id);store.owned(caller,workflow);
        return run(caller,workflow);
    }
    Onboarding get(String caller,String id) {
        caller=InputValidation.text(caller,512);
        return response(store.owned(caller,InputValidation.identifier(id)));
    }
    /** The phone comes from the approved snapshot, so whoever asks for delivery cannot redirect it. */
    DeliverActivationResponse deliverActivation(String caller,DeliverActivationRequest incoming) {
        caller=InputValidation.text(caller,512);
        if(!incoming.getIdempotencyKey().matches("[A-Za-z0-9._:-]{1,128}"))throw Errors.invalid();
        var row=store.owned(caller,InputValidation.identifier(incoming.getOnboardingId()));
        if(!row.state().equals("COMPLETED"))throw Errors.failure(io.grpc.Status.FAILED_PRECONDITION,"ONBOARDING_NOT_COMPLETED");
        if(!clock.instant().isBefore(row.activationExpires()))throw Errors.failure(io.grpc.Status.FAILED_PRECONDITION,"ACTIVATION_EXPIRED");
        BeginOnboardingRequest request;
        try { request=BeginOnboardingRequest.parseFrom(row.request()); }
        catch (InvalidProtocolBufferException ex) { throw new IllegalStateException("Invalid persisted onboarding request"); }
        String phone=request.getPersonal().getPhoneNum();
        if(phone.isEmpty())throw Errors.failure(io.grpc.Status.FAILED_PRECONDITION,"PHONE_REQUIRED");
        if(messages==null)throw Errors.failure(io.grpc.Status.FAILED_PRECONDITION,"ACTIVATION_DELIVERY_NOT_CONFIGURED");
        var receipt=receipts.open(row.id(),row.caller(),row.encryptedReceipt());
        store.receiptRead(row);
        try {
            messages.deliverActivation("activation:"+row.id()+":"+fingerprint(incoming),new OpeningProvider.ActivationInvitation(
                    row.id(),phone,request.getLoginIdentifier(),receipt.getActivationSecret(),row.activationExpires()));
        } catch (OpeningException failure) { throw Errors.failure(io.grpc.Status.UNAVAILABLE,"ACTIVATION_DELIVERY_UNAVAILABLE"); }
        store.activationDelivered(row);
        return DeliverActivationResponse.newBuilder().setMaskedPhone("\u2022\u2022\u2022"+phone.substring(phone.length()-4)).build();
    }
    CompanyMigration beginBatch(String caller,BeginCompanyMigrationRequest request) {
        if(migration==null)throw Errors.failure(io.grpc.Status.FAILED_PRECONDITION,"KAFKA_MIGRATION_REQUIRED");
        caller=InputValidation.text(caller,512); UUID id=migration.beginBatch(caller,request);
        String owner=caller; return migration.batch(caller,id,child->response(store.owned(owner,child)));
    }
    CompanyMigration getBatch(String caller,String id) {
        if(migration==null)throw Errors.failure(io.grpc.Status.FAILED_PRECONDITION,"KAFKA_MIGRATION_REQUIRED");
        caller=InputValidation.text(caller,512); String owner=caller;
        return migration.batch(caller,InputValidation.identifier(id),child->response(store.owned(owner,child)));
    }
    private Onboarding run(String caller,UUID id) {
        var current=store.owned(caller,id);
        if(store.kafkaMode(id)) {
            if(migration==null)throw Errors.failure(io.grpc.Status.FAILED_PRECONDITION,"KAFKA_MIGRATION_REQUIRED");
            return response(current); // Durable inbox/outbox workers automatically recover pending Kafka work.
        }
        if (current.state().equals("COMPLETED") || current.state().equals("REJECTED")) return response(current);
        var claimed=store.claim(caller,id,ids.nextId());
        if (claimed.isEmpty()) return response(store.owned(caller,id));
        WorkflowStore.Row row=claimed.get();
        BeginOnboardingRequest request;
        try { request=BeginOnboardingRequest.parseFrom(row.request()); }
        catch (InvalidProtocolBufferException ex) { throw new IllegalStateException("Invalid persisted onboarding request"); }
        // Reject missing/inactive companies before creating user records. Stage 3
        // repeats this check after profile creation because remote state can change.
        if (row.completedStep()==0) {
            try { remote.requireActiveCompany(row.company()); }
            catch (DependencyGateway.Failure failure) {
                store.failure(row,failure.reason,failure.retryable);
                return response(store.owned(caller,id));
            }
        }
        while (row.completedStep()<5) {
            int next=row.completedStep()+1;
            UUID user=null,profile=null;
            byte[] receipt=null;Instant expiry=null;
            try {
                switch(next) {
                    case 1 -> user=remote.provision(row.id(),request);
                    case 2 -> remote.createProfile(row.id(),row.user(),request);
                    case 3 -> remote.requireActiveCompany(row.company());
                    case 4 -> profile=remote.grantMembership(row.id(),row.user(),row.company(),request);
                    case 5 -> {
                        var activation=remote.issueActivation(row.id(),row.user(),request);
                        receipt=receipts.seal(row.id(),row.caller(),activation);
                        expiry=InputValidation.instant(activation.getExpiresAt());
                    }
                    default -> throw new IllegalStateException("Invalid workflow step");
                }
            } catch (DependencyGateway.Failure failure) {
                store.failure(row,failure.reason,failure.retryable);
                return response(store.owned(caller,id));
            }
            var advanced=store.advance(row,next,user,profile,receipt,expiry);
            if (advanced.isEmpty()) return response(store.owned(caller,id));
            row=advanced.get();
        }
        return response(row);
    }
    private Onboarding response(WorkflowStore.Row row) {
        var result=Onboarding.newBuilder().setOnboardingId(row.id().toString()).setLegalEntityId(row.company().toString())
                .setState(OnboardingState.valueOf("ONBOARDING_STATE_"+row.state())).setLastCompletedStepValue(row.completedStep())
                .setCreatedAt(InputValidation.timestamp(row.createdAt())).setUpdatedAt(InputValidation.timestamp(row.updatedAt()));
        if (row.user()!=null) result.setUserId(row.user().toString());
        if (row.profile()!=null) result.setProfileId(row.profile().toString());
        if (row.failure()!=null) result.setFailureReason(row.failure());
        if(migration!=null)migration.metadata(row.id(),result);
        if (row.state().equals("COMPLETED")) {
            result.setActivationExpiresAt(InputValidation.timestamp(row.activationExpires()));
            if (clock.instant().isBefore(row.activationExpires())) {
                var receipt=receipts.open(row.id(),row.caller(),row.encryptedReceipt());
                store.receiptRead(row);
                result.setActivationSecret(receipt.getActivationSecret());
            } else result.setFailureReason("ACTIVATION_EXPIRED");
        }
        return result.build();
    }
    private static String fingerprint(com.google.protobuf.MessageLite request) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(request.toByteArray())); }
        catch (NoSuchAlgorithmException ex) { throw new IllegalStateException("SHA-256 unavailable"); }
    }
}
