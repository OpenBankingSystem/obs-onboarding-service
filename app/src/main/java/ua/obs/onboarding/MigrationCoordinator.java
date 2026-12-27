package ua.obs.onboarding;

import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import ua.obs.onboarding.audit.AuditContext;
import ua.obs.onboarding.audit.AuditTrail;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Types;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.obs.access.api.v1.*;
import ua.obs.auth.api.v1.*;
import ua.obs.messaging.*;
import ua.obs.onboarding.api.v1.*;
import ua.obs.onboarding.corporatewire.v1.*;
import ua.obs.rules.api.v1.*;
import ua.obs.userprofile.api.v1.*;

/** Kafka commands drive a durable, per-employee saga. Every next command shares its state transaction. */
@Service
@ConditionalOnProperty(prefix="obs.messaging",name="enabled",havingValue="true")
final class MigrationCoordinator implements MessageHandler {
    private final JdbcClient jdbc;
    private final WorkflowStore workflows;
    private final ReliableKafkaStore messages;
    private final ReliableMessages envelopes;
    private final TransactionTemplate transaction;
    private final ReceiptCodec receipts;
    private final UuidV7Generator ids;
    private final Clock clock;
    private final AuditTrail centralAudit;

    MigrationCoordinator(JdbcClient jdbc,WorkflowStore workflows,ReliableKafkaStore messages,ReliableMessages envelopes,
            PlatformTransactionManager manager,ReceiptCodec receipts,UuidV7Generator ids,Clock clock,AuditTrail centralAudit) {
        this.jdbc=jdbc;this.workflows=workflows;this.messages=messages;this.envelopes=envelopes;
        this.transaction=new TransactionTemplate(manager);transaction.setTimeout(10);
        this.receipts=receipts;this.ids=ids;this.clock=clock;this.centralAudit=centralAudit;
    }

    UUID begin(String caller,BeginOnboardingRequest incoming) {
        InputValidation.text(caller,512); var request=MigrationInputValidation.employee(incoming,clock);
        return transaction.execute(tx -> {
            var row=workflows.create(caller,request.getIdempotencyKey(),fingerprint(request.toByteArray()),request);
            if(!isAsync(row.id()) && !row.state().equals("PENDING")) throw Errors.failure(Status.FAILED_PRECONDITION,"WORKFLOW_MODE_CONFLICT");
            if(!isAsync(row.id())) start(row,request,null);
            return row.id();
        });
    }

    UUID beginBatch(String caller,BeginCompanyMigrationRequest incoming) {
        InputValidation.text(caller,512); var request=MigrationInputValidation.batch(incoming,clock);
        return transaction.execute(tx -> {
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))")
                    .param("key","migration:"+caller.length()+":"+caller+request.getIdempotencyKey()).query((rs,n)->true).single();
            var prior=jdbc.sql("SELECT id,fingerprint FROM onboarding.migration_batches WHERE caller=:caller AND idempotency_key=:key")
                    .param("caller",caller).param("key",request.getIdempotencyKey()).query((rs,n)->new String[]{rs.getString("id"),rs.getString("fingerprint")}).optional();
            String digest=fingerprint(request.toByteArray());
            if(prior.isPresent()) {
                if(!digest.equals(prior.get()[1])) throw Errors.failure(Status.FAILED_PRECONDITION,"IDEMPOTENCY_CONFLICT");
                return UUID.fromString(prior.get()[0]);
            }
            UUID id=ids.nextId();
            String operation=request.hasCompanyDetails()?"CORPORATE_REGISTER_ACTIVE":"CORPORATE_VALIDATE";
            var message=command(id,"corporate",operation,commandId -> request.hasCompanyDetails()
                    ?RegisterClientRequest.newBuilder().setIdempotencyKey(commandId).setDetails(request.getCompanyDetails()).build().toByteArray()
                    :ReadClientRequest.newBuilder().setClientId(request.getLegalEntityId()).build().toByteArray());
            jdbc.sql("""
                    INSERT INTO onboarding.migration_batches(id,caller,idempotency_key,fingerprint,request,legal_entity_id,state,current_command_id,current_operation)
                    VALUES (:id,:caller,:key,:fingerprint,:request,:company,'RUNNING',:command,:operation)
                    """).param("id",id).param("caller",caller).param("key",request.getIdempotencyKey()).param("fingerprint",digest)
                    .param("request",request.toByteArray()).param("company",optionalId(request.getLegalEntityId()),Types.OTHER)
                    .param("command",UUID.fromString(message.commandId())).param("operation",operation).update();
            // Lock the whole selected set in a consistent order before reserving it.
            workflows.lockEmployees(request.getSourceSystem(),request.getEmployeesList());
            for(var employee:request.getEmployeesList()) {
                boolean exists=jdbc.sql("SELECT EXISTS(SELECT 1 FROM onboarding.workflows WHERE (source_system=:source AND source_subject_id=:subject) OR login_identifier=:login) OR EXISTS(SELECT 1 FROM onboarding.migration_employee_reservations WHERE (source_system=:source AND source_subject_id=:subject) OR login_identifier=:login)")
                        .param("source",request.getSourceSystem()).param("subject",employee.getSourceSubjectId()).param("login",employee.getLoginIdentifier()).query(Boolean.class).single();
                if(exists)throw Errors.failure(Status.ALREADY_EXISTS,"ONBOARDING_SUBJECT_OR_LOGIN_EXISTS");
                jdbc.sql("INSERT INTO onboarding.migration_employee_reservations(migration_id,source_system,source_subject_id,login_identifier) VALUES (:id,:source,:subject,:login)")
                        .param("id",id).param("source",request.getSourceSystem()).param("subject",employee.getSourceSubjectId()).param("login",employee.getLoginIdentifier()).update();
            }
            messages.enqueue(message);
            centralAudit.success(AuditContext.workload(caller).withClient(optionalId(request.getLegalEntityId())), "COMPANY_MIGRATION_CREATED", "CREATE", "COMPANY_MIGRATION", id.toString(), null);
            return id;
        });
    }

    CompanyMigration batch(String caller,UUID id,java.util.function.Function<UUID,Onboarding> response) {
        var batch=jdbc.sql("SELECT * FROM onboarding.migration_batches WHERE id=:id AND caller=:caller")
                .param("id",id).param("caller",caller).query((rs,n)->CompanyMigration.newBuilder().setMigrationId(id.toString())
                        .setLegalEntityId(rs.getString("legal_entity_id")==null?"":rs.getString("legal_entity_id"))
                        .setState(OnboardingState.valueOf("ONBOARDING_STATE_"+rs.getString("state")))
                        .setFailureReason(rs.getString("failure_reason")==null?"":rs.getString("failure_reason"))
                        .setCreatedAt(InputValidation.timestamp(rs.getTimestamp("created_at").toInstant()))
                        .setUpdatedAt(InputValidation.timestamp(rs.getTimestamp("updated_at").toInstant()))
                        .setRulesVersion(parseBatch(rs.getBytes("request")).getRulesVersion())).optional()
                .orElseThrow(()->Errors.failure(Status.NOT_FOUND,"MIGRATION_NOT_FOUND"));
        var children=jdbc.sql("SELECT id FROM onboarding.workflows WHERE migration_id=:id ORDER BY id").param("id",id).query(UUID.class).list();
        children.forEach(child->batch.addEmployees(response.apply(child)));
        if(batch.getFailureReason().isEmpty() && !children.isEmpty()) {
            if(batch.getEmployeesList().stream().allMatch(e->e.getState()==OnboardingState.ONBOARDING_STATE_COMPLETED))
                batch.setState(OnboardingState.ONBOARDING_STATE_COMPLETED);
            else if(batch.getEmployeesList().stream().anyMatch(e->e.getState()==OnboardingState.ONBOARDING_STATE_REJECTED))
                batch.setState(OnboardingState.ONBOARDING_STATE_REJECTED).setFailureReason("EMPLOYEE_REJECTED");
        }
        return batch.build();
    }

    boolean isAsync(UUID id) {
        return jdbc.sql("SELECT workflow_mode='KAFKA' FROM onboarding.workflows WHERE id=:id").param("id",id).query(Boolean.class).optional().orElse(false);
    }
    void metadata(UUID id,Onboarding.Builder response) {
        jdbc.sql("SELECT rules_version,migration_classification,current_operation,request,migration_id FROM onboarding.workflows WHERE id=:id AND workflow_mode='KAFKA'")
                .param("id",id).query((rs,n)-> {
                    response.setRulesVersion(rs.getString("rules_version"));
                    response.setSourceSubjectId(parseEmployee(rs.getBytes("request")).getSourceSubjectId());
                    if(rs.getString("migration_id")!=null)response.setMigrationId(rs.getString("migration_id"));
                    if(rs.getString("migration_classification")!=null) response.setMigrationClassification(rs.getString("migration_classification"));
                    if(rs.getString("current_operation")!=null) response.setPendingOperation(rs.getString("current_operation"));
                    return true;
                }).optional();
    }

    @Override public MessageResult handle(ReliableMessage reply,byte[] body) {
        if(!reply.target().equals("onboarding") || reply.outcome().equals("COMMAND")) throw new IllegalArgumentException("REPLY_REQUIRED");
        UUID id=InputValidation.identifier(reply.workflowId());
        transaction.executeWithoutResult(tx -> {
            var batch=jdbc.sql("SELECT caller,request,current_command_id,current_operation FROM onboarding.migration_batches WHERE id=:id FOR UPDATE")
                    .param("id",id).query((rs,n)->new BatchReply(rs.getString("caller"),rs.getBytes("request"),rs.getString("current_command_id"),rs.getString("current_operation"))).optional();
            if(batch.isPresent()) { processBatch(id,batch.get(),reply,body);return; }
            // Serialize siblings on their parent before locking their own row.
            jdbc.sql("SELECT b.id FROM onboarding.migration_batches b JOIN onboarding.workflows w ON w.migration_id=b.id WHERE w.id=:id FOR UPDATE OF b")
                    .param("id",id).query(UUID.class).optional();
            var current=jdbc.sql("SELECT caller,request,async_phase,current_command_id,current_operation,approved_policy FROM onboarding.workflows WHERE id=:id AND workflow_mode='KAFKA' FOR UPDATE")
                    .param("id",id).query((rs,n)->new Current(rs.getString("caller"),rs.getBytes("request"),rs.getInt("async_phase"),
                            rs.getString("current_command_id"),rs.getString("current_operation"),rs.getBytes("approved_policy"))).optional()
                    .orElseThrow(()->new IllegalArgumentException("WORKFLOW_NOT_FOUND"));
            if(!matches(reply,current.command(),current.operation())) return; // A completed command's late duplicate is harmless.
            var row=workflows.owned(current.caller(),id);
            if(reply.outcome().equals("REJECTED")) { reject(row,new String(body,StandardCharsets.UTF_8));refreshBatch(id);return; }
            if(!reply.outcome().equals("SUCCESS")) throw new IllegalArgumentException("REPLY_OUTCOME_INVALID");
            var input=parseEmployee(current.request());
            try {
                switch(current.phase()) {
                    case 0 -> {
                        var decision=EvaluateMigrationResponse.parseFrom(body);
                        validateDecision(input,decision);
                        jdbc.sql("UPDATE onboarding.workflows SET approved_policy=:policy,migration_classification=:classification WHERE id=:id")
                                .param("policy",decision.getPolicy().toByteArray()).param("classification",decision.getClassification()).param("id",id).update();
                    }
                    case 1,4 -> validateCompany(row.company(),CorporateClient.parseFrom(body));
                    case 2 -> {
                        var identity=ProvisionCustomerIdentityResponse.parseFrom(body);
                        if(identity.getStatus()!=IdentityStatus.IDENTITY_STATUS_PENDING_ACTIVATION) throw new IllegalArgumentException("IDENTITY_NOT_PENDING");
                        updateStep(row,1,InputValidation.identifier(identity.getUserId()),null,null,null);
                    }
                    case 3 -> {
                        var profile=UserProfile.parseFrom(body);
                        if(!profile.getUserId().equals(row.user().toString())||profile.getVersion()<1) throw new IllegalArgumentException("PROFILE_INVALID_RESPONSE");
                        updateStep(row,2,null,null,null,null);
                    }
                    case 5 -> {
                        var membership=AccessMembership.parseFrom(body);
                        if(!membership.getUserId().equals(row.user().toString())||!membership.getLegalEntityId().equals(row.company().toString())
                                ||membership.getStatus()!=MembershipStatus.MEMBERSHIP_STATUS_ACTIVE||membership.getRevision()<1
                                ||!membership.getPolicy().equals(MembershipPolicy.parseFrom(current.policy()))) throw new IllegalArgumentException("MEMBERSHIP_INVALID_RESPONSE");
                        updateStep(row,4,null,InputValidation.identifier(membership.getProfileId()),null,null);
                    }
                    case 6 -> {
                        var activation=IssueActivationGrantResponse.parseFrom(body);
                        Instant expiry=InputValidation.instant(activation.getExpiresAt());
                        byte[] secret=java.util.Base64.getUrlDecoder().decode(activation.getActivationSecret());
                        if(!activation.hasExpiresAt()||secret.length!=32
                                ||!java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(secret).equals(activation.getActivationSecret())) throw new IllegalArgumentException("ACTIVATION_INVALID_RESPONSE");
                        updateStep(row,5,null,null,receipts.seal(row.id(),row.caller(),activation),expiry);
                    }
                    default -> throw new IllegalArgumentException("WORKFLOW_PHASE_INVALID");
                }
                if(current.phase()==4) updateStep(workflows.owned(current.caller(),id),3,null,null,null,null);
                if(current.phase()<6) enqueueNext(workflows.owned(current.caller(),id),input,current.phase()+1);
                else jdbc.sql("UPDATE onboarding.workflows SET current_command_id=NULL,current_operation=NULL WHERE id=:id").param("id",id).update();
                refreshBatch(id);
            } catch(InvalidProtocolBufferException ex) { throw new IllegalArgumentException("DEPENDENCY_REPLY_INVALID"); }
        });
        return MessageResult.consumed();
    }

    private void refreshBatch(UUID employee) {
        var changed = jdbc.sql("""
                WITH desired AS (
                    SELECT b.id,
                        CASE WHEN EXISTS(SELECT 1 FROM onboarding.workflows w WHERE w.migration_id=b.id AND w.state='REJECTED') THEN 'REJECTED'
                            WHEN NOT EXISTS(SELECT 1 FROM onboarding.workflows w WHERE w.migration_id=b.id AND w.state<>'COMPLETED') THEN 'COMPLETED' ELSE 'RUNNING' END AS next_state,
                        CASE WHEN EXISTS(SELECT 1 FROM onboarding.workflows w WHERE w.migration_id=b.id AND w.state='REJECTED') THEN 'EMPLOYEE_REJECTED' ELSE NULL END AS next_failure
                    FROM onboarding.migration_batches b WHERE b.id=(SELECT migration_id FROM onboarding.workflows WHERE id=:employee)
                )
                UPDATE onboarding.migration_batches b SET updated_at=clock_timestamp(),state=d.next_state,failure_reason=d.next_failure
                FROM desired d WHERE b.id=d.id AND (b.state IS DISTINCT FROM d.next_state OR b.failure_reason IS DISTINCT FROM d.next_failure)
                RETURNING b.id,b.caller,b.legal_entity_id,b.state,b.failure_reason
                """).param("employee",employee).query((rs,n) -> new BatchTransition(rs.getObject("id",UUID.class), rs.getString("caller"),
                        rs.getObject("legal_entity_id",UUID.class),rs.getString("state"),rs.getString("failure_reason"))).list();
        for (var row : changed) centralAudit.outcome(AuditContext.workload(row.caller()).withClient(row.company()),
                row.state().equals("COMPLETED") ? "COMPANY_MIGRATION_COMPLETED" : "COMPANY_MIGRATION_REJECTED", "UPDATE", "COMPANY_MIGRATION", row.id().toString(), null,
                row.state().equals("REJECTED") ? "DENIED" : "SUCCESS", row.failure());
    }
    private record BatchTransition(UUID id,String caller,UUID company,String state,String failure) { }
    @org.springframework.scheduling.annotation.Scheduled(fixedDelayString="${obs.onboarding.command-redrive-delay:60000}")
    void redrivePendingCommands() {
        transaction.executeWithoutResult(tx -> {
            var pending=jdbc.sql("""
                    SELECT o.message_id FROM onboarding.messaging_outbox o
                    WHERE o.state='PUBLISHED' AND o.published_at<clock_timestamp()-interval '60 seconds'
                        AND (EXISTS(SELECT 1 FROM onboarding.workflows w WHERE w.current_command_id=o.message_id)
                            OR EXISTS(SELECT 1 FROM onboarding.migration_batches b WHERE b.current_command_id=o.message_id))
                    ORDER BY o.sequence FOR UPDATE OF o SKIP LOCKED LIMIT 100
                    """).query(UUID.class).list();
            pending.forEach(messages::requeuePublished);
        });
    }
    private void start(WorkflowStore.Row row,BeginOnboardingRequest request,UUID migration) {
        jdbc.sql("UPDATE onboarding.workflows SET workflow_mode='KAFKA',migration_id=:migration,rules_version=:version,state='RUNNING' WHERE id=:id")
                .param("migration",migration,Types.OTHER).param("version",request.getRulesVersion()).param("id",row.id()).update();
        workflows.recordKafkaTransition(row.caller(),row.id(),OnboardingEventType.ONBOARDING_EVENT_TYPE_RUNNING);
        enqueueNext(workflows.owned(row.caller(),row.id()),request,0);
    }
    private void enqueueNext(WorkflowStore.Row row,BeginOnboardingRequest request,int phase) {
        String target=switch(phase){case 0->"rules";case 1,4->"corporate";case 2,6->"auth";case 3->"profile";case 5->"access";default->throw new IllegalArgumentException();};
        String operation=switch(phase){case 0->"RULES_EVALUATE";case 1,4->"CORPORATE_VALIDATE";case 2->"AUTH_PROVISION";case 3->"PROFILE_CREATE";case 5->"ACCESS_GRANT";case 6->"AUTH_ACTIVATION";default->throw new IllegalArgumentException();};
        var message=command(row.id(),target,operation,commandId -> {
            switch(phase) {
                case 0: return EvaluateMigrationRequest.newBuilder().setRulesVersion(request.getRulesVersion()).addAllLegacyRoles(request.getLegacyRolesList())
                        .addAllLegacyPermissions(request.getLegacyPermissionsList()).build().toByteArray();
                case 1,4: return ReadClientRequest.newBuilder().setClientId(row.company().toString()).build().toByteArray();
                case 2: return ProvisionCustomerIdentityRequest.newBuilder().setIdempotencyKey(commandId).setSourceSystem(request.getSourceSystem()).setSourceSubjectId(request.getSourceSubjectId()).build().toByteArray();
                case 3:
                    var profile=CreateUserRequest.newBuilder().setIdempotencyKey(commandId).setUserId(row.user().toString()).setPersonal(request.getPersonal());
                    if(request.hasSettings())profile.setSettings(request.getSettings());return profile.build().toByteArray();
                case 5:
                    byte[] policy=jdbc.sql("SELECT approved_policy FROM onboarding.workflows WHERE id=:id").param("id",row.id()).query(byte[].class).single();
                    try { return GrantMembershipRequest.newBuilder().setIdempotencyKey(commandId).setUserId(row.user().toString()).setLegalEntityId(row.company().toString())
                            .setPolicy(MembershipPolicy.parseFrom(policy)).build().toByteArray(); }
                    catch(InvalidProtocolBufferException ex){throw new IllegalArgumentException("RULES_DECISION_INVALID");}
                case 6: return IssueActivationGrantRequest.newBuilder().setIdempotencyKey(commandId).setUserId(row.user().toString()).setLoginIdentifier(request.getLoginIdentifier()).build().toByteArray();
                default: throw new IllegalArgumentException();
            }
        });
        jdbc.sql("UPDATE onboarding.workflows SET async_phase=:phase,current_command_id=:command,current_operation=:operation,updated_at=clock_timestamp() WHERE id=:id")
                .param("phase",phase).param("command",UUID.fromString(message.commandId())).param("operation",operation).param("id",row.id()).update();
        messages.enqueue(message);
    }
    private ReliableMessage command(UUID workflow,String target,String operation,java.util.function.Function<String,byte[]> payload) {
        // Generate the command ID before building the domain idempotency key.
        return envelopes.createCommand(workflow,target,operation,payload);
    }
    private void updateStep(WorkflowStore.Row row,int step,UUID user,UUID profile,byte[] receipt,Instant expires) {
        int changed=jdbc.sql("""
                UPDATE onboarding.workflows SET completed_step=:step,user_id=COALESCE(:user,user_id),profile_id=COALESCE(:profile,profile_id),
                    encrypted_receipt=COALESCE(:receipt,encrypted_receipt),activation_expires_at=COALESCE(:expires,activation_expires_at),
                    state=CASE WHEN :step=5 THEN 'COMPLETED' ELSE 'RUNNING' END,updated_at=clock_timestamp()
                WHERE id=:id AND workflow_mode='KAFKA' AND completed_step=:prior AND state='RUNNING'
                """).param("step",step).param("user",user,Types.OTHER).param("profile",profile,Types.OTHER).param("receipt",receipt,Types.BINARY)
                .param("expires",expires==null?null:expires.atOffset(java.time.ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE)
                .param("id",row.id()).param("prior",step-1).update();
        if(changed!=1)throw new IllegalStateException("WORKFLOW_STEP_CONFLICT");
        workflows.recordKafkaTransition(row.caller(),row.id(),step==5?OnboardingEventType.ONBOARDING_EVENT_TYPE_COMPLETED:OnboardingEventType.ONBOARDING_EVENT_TYPE_STEP_COMPLETED);
    }
    private void reject(WorkflowStore.Row row,String reason) {
        if(!reason.matches("[A-Z][A-Z0-9_]{0,99}"))throw new IllegalArgumentException("REJECTION_CODE_INVALID");
        jdbc.sql("UPDATE onboarding.workflows SET state='REJECTED',failure_reason=:reason,current_command_id=NULL,current_operation=NULL,updated_at=clock_timestamp() WHERE id=:id")
                .param("reason",reason).param("id",row.id()).update();
        workflows.recordKafkaTransition(row.caller(),row.id(),OnboardingEventType.ONBOARDING_EVENT_TYPE_REJECTED);
    }
    private void processBatch(UUID id,BatchReply batch,ReliableMessage reply,byte[] body) {
        if(!matches(reply,batch.command(),batch.operation()))return;
        var snapshot=parseBatch(batch.request());
        if(reply.outcome().equals("REJECTED")) {
            String reason=new String(body,StandardCharsets.UTF_8);
            if(!reason.matches("[A-Z][A-Z0-9_]{0,99}"))throw new IllegalArgumentException("REJECTION_CODE_INVALID");
            jdbc.sql("UPDATE onboarding.migration_batches SET state='REJECTED',failure_reason=:reason,current_command_id=NULL,current_operation=NULL,updated_at=clock_timestamp() WHERE id=:id")
                    .param("reason",reason).param("id",id).update();
            centralAudit.outcome(AuditContext.workload(batch.caller()).withClient(optionalId(snapshot.getLegalEntityId())), "COMPANY_MIGRATION_REJECTED", "UPDATE", "COMPANY_MIGRATION", id.toString(), null, "DENIED", reason);
            return;
        }
        if(!reply.outcome().equals("SUCCESS"))throw new IllegalArgumentException("REPLY_OUTCOME_INVALID");
        try {
            var company=CorporateClient.parseFrom(body); UUID companyId=InputValidation.identifier(company.getClientId());
            validateCompany(snapshot.getLegalEntityId().isEmpty()?companyId:InputValidation.identifier(snapshot.getLegalEntityId()),company);
            if(snapshot.hasCompanyDetails() && !matchesCompanySnapshot(snapshot.getCompanyDetails(),company.getDetails()))
                throw new IllegalArgumentException("COMPANY_SNAPSHOT_MISMATCH");
            for(var e:snapshot.getEmployeesList()) {
                var input=BeginOnboardingRequest.newBuilder().setIdempotencyKey("migration:"+id+":"+fingerprint(e.getSourceSubjectId().getBytes(StandardCharsets.UTF_8)).substring(0,32))
                        .setLegalEntityId(companyId.toString()).setSourceSystem(snapshot.getSourceSystem()).setSourceSubjectId(e.getSourceSubjectId()).setLoginIdentifier(e.getLoginIdentifier())
                        .setPersonal(e.getPersonal()).setRulesVersion(snapshot.getRulesVersion()).addAllLegacyRoles(e.getLegacyRolesList()).addAllLegacyPermissions(e.getLegacyPermissionsList());
                if(e.hasSettings())input.setSettings(e.getSettings());
                var request=input.build();
                var row=workflows.create(batch.caller(),request.getIdempotencyKey(),fingerprint(request.toByteArray()),request,id);
                start(row,request,id);
            }
            jdbc.sql("UPDATE onboarding.migration_batches SET legal_entity_id=:company,current_command_id=NULL,current_operation=NULL,updated_at=clock_timestamp() WHERE id=:id")
                    .param("company",companyId).param("id",id).update();
            centralAudit.success(AuditContext.workload(batch.caller()).withClient(companyId), "COMPANY_MIGRATION_COMPANY_CONFIRMED", "UPDATE", "COMPANY_MIGRATION", id.toString(), null);
        }catch(InvalidProtocolBufferException ex){throw new IllegalArgumentException("COMPANY_REPLY_INVALID");}
    }
    private static boolean matches(ReliableMessage reply,String expected,String operation) {
        if(expected==null||!reply.commandId().equals(expected))return false;
        if(!reply.operation().equals(operation))throw new IllegalArgumentException("REPLY_OPERATION_MISMATCH");
        String peer=switch(operation){case "RULES_EVALUATE"->"rules";case "CORPORATE_VALIDATE","CORPORATE_REGISTER_ACTIVE"->"corporate";
            case "AUTH_PROVISION","AUTH_ACTIVATION"->"auth";case "PROFILE_CREATE"->"profile";case "ACCESS_GRANT"->"access";default->throw new IllegalArgumentException();};
        if(!peer.equals(reply.source()))throw new IllegalArgumentException("REPLY_SOURCE_MISMATCH");
        return true;
    }
    private static void validateCompany(UUID expected,CorporateClient company) {
        if(!expected.toString().equals(company.getClientId())||company.getState()!=ClientState.CLIENT_STATE_ACTIVE||company.getRevision()<1
                ||!company.hasDetails()||company.getDetails().getLegalName().isBlank())throw new IllegalArgumentException("COMPANY_INVALID_RESPONSE");
    }
    private static boolean matchesCompanySnapshot(ClientDetails original,ClientDetails saved) {
        // Corporate canonicalizes text and country codes. Retain the original
        // approved snapshot, but compare the identity it actually registered.
        return saved.getKind()==original.getKind() && saved.getLegalName().equals(original.getLegalName().strip())
                && saved.getIdentifier().getScheme()==original.getIdentifier().getScheme()
                && saved.getIdentifier().getCountryCode().equals(original.getIdentifier().getCountryCode().strip().toUpperCase(java.util.Locale.ROOT))
                && saved.getIdentifier().getValue().equals(original.getIdentifier().getValue().strip())
                && saved.getBankReference().getProviderCode().equals(original.getBankReference().getProviderCode().strip())
                && saved.getBankReference().getBankClientId().equals(original.getBankReference().getBankClientId().strip());
    }
    private static void validateDecision(BeginOnboardingRequest input,EvaluateMigrationResponse response) {
        if(!response.getRulesVersion().equals(input.getRulesVersion())||!response.hasPolicy()||response.getPolicy().getRolesCount()!=0
                ||!response.getUnknownFields().asMap().isEmpty()||!response.getPolicy().getUnknownFields().asMap().isEmpty()
                ||response.getPolicy().hasValidFrom()||response.getPolicy().hasValidUntil()
                ||!java.util.Set.of("OWNER","REGULAR","LEGAL","VIEWER").contains(response.getClassification())
                ||!response.getPolicy().getPositionDisplayName().equals(switch(response.getClassification()){case "OWNER"->"Owner";case "REGULAR"->"Regular";case "LEGAL"->"Legal";default->"Viewer";}))throw new IllegalArgumentException("RULES_INVALID_RESPONSE");
        var allowed=java.util.Map.ofEntries(java.util.Map.entry("CORPORATE_DETAILS_READ","READ"),java.util.Map.entry("ACCOUNTS_READ","READ"),
                java.util.Map.entry("PAYMENTS_READ","READ"),java.util.Map.entry("DOCUMENTS_READ","READ"),java.util.Map.entry("PAYMENTS_CREATE","CREATE"),
                java.util.Map.entry("PAYMENTS_UPDATE","UPDATE"),java.util.Map.entry("DOCUMENTS_CREATE","CREATE"),java.util.Map.entry("PAYMENTS_APPROVE","APPROVE"),
                java.util.Map.entry("ACCESS_MANAGE","MANAGE"),java.util.Map.entry("SIGNATURE_MATRIX_READ","READ"),java.util.Map.entry("SIGNATURE_GROUPS_MANAGE","MANAGE"),
                java.util.Map.entry("SIGNATURE_GROUP_MEMBERS_MANAGE","MANAGE"),java.util.Map.entry("SIGNATURE_ORDER_MANAGE","MANAGE"),
                java.util.Map.entry("SIGNATURE_APPROVAL_RULES_MANAGE","MANAGE"),java.util.Map.entry("SIGNATURE_OTP_MANAGE","MANAGE"));
        var seen=new java.util.HashSet<String>();
        for(var grant:response.getPolicy().getOverridesList())if(!grant.getAction().equals(allowed.get(grant.getFeatureCode()))
                ||grant.getEffect()!=PermissionEffect.PERMISSION_EFFECT_ALLOW||!grant.getResourceType().isEmpty()||!grant.getResourceId().isEmpty()
                ||!grant.getUnknownFields().asMap().isEmpty()||!seen.add(grant.getFeatureCode()))throw new IllegalArgumentException("RULES_INVALID_RESPONSE");
        int expected=switch(response.getClassification()){case "OWNER"->15;case "REGULAR","LEGAL"->3;default->0;};
        if(seen.size()!=expected||expected==3&&!seen.equals(java.util.Set.of("DOCUMENTS_READ","DOCUMENTS_CREATE","ACCESS_MANAGE")))throw new IllegalArgumentException("RULES_INVALID_RESPONSE");
    }
    private static UUID optionalId(String value){return value.isEmpty()?null:InputValidation.identifier(value);}
    private static BeginOnboardingRequest parseEmployee(byte[] data){try{return BeginOnboardingRequest.parseFrom(data);}catch(InvalidProtocolBufferException ex){throw new IllegalStateException("SNAPSHOT_INVALID");}}
    private static BeginCompanyMigrationRequest parseBatch(byte[] data){try{return BeginCompanyMigrationRequest.parseFrom(data);}catch(InvalidProtocolBufferException ex){throw new IllegalStateException("SNAPSHOT_INVALID");}}
    private static String fingerprint(byte[] data){try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));}catch(NoSuchAlgorithmException ex){throw new IllegalStateException();}}
    private record Current(String caller,byte[] request,int phase,String command,String operation,byte[] policy) { }
    private record BatchReply(String caller,byte[] request,String command,String operation) { }
}
