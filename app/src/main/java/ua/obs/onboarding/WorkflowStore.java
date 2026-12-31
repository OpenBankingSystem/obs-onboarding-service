package ua.obs.onboarding;

import io.grpc.Status;
import ua.obs.onboarding.audit.AuditContext;
import ua.obs.onboarding.audit.AuditTrail;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.obs.onboarding.api.v1.BeginOnboardingRequest;
import ua.obs.onboarding.api.v1.OnboardingEvent;
import ua.obs.onboarding.api.v1.OnboardingEventType;
import ua.obs.onboarding.api.v1.OnboardingState;

/** Every transaction is short and local. No dependency RPC may execute here. */
@Repository
class WorkflowStore {
    private final JdbcClient jdbc;
    private final UuidV7Generator ids;
    private final TransactionTemplate transaction;
    private final AuditTrail centralAudit;
    WorkflowStore(JdbcClient jdbc, UuidV7Generator ids, PlatformTransactionManager manager, AuditTrail centralAudit) {
        this.jdbc = jdbc; this.ids = ids; this.transaction = new TransactionTemplate(manager);
        transaction.setTimeout(5);
        this.centralAudit = centralAudit;
    }
    record Row(UUID id, String caller, String fingerprint, byte[] request, UUID company, UUID user, UUID profile,
               String state, int completedStep, long fence, UUID leaseOwner, Instant leaseUntil, byte[] encryptedReceipt,
               Instant activationExpires, String failure, Instant createdAt, Instant updatedAt, long eventSequence) {
        @Override public String toString() { return "OnboardingWorkflow[REDACTED]"; }
    }
    Row create(String caller, String key, String fingerprint, BeginOnboardingRequest request) {
        return create(caller,key,fingerprint,request,null);
    }
    Row create(String caller, String key, String fingerprint, BeginOnboardingRequest request,UUID migration) {
        try {
            return transaction.execute(tx -> {
                jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))")
                        .param("key","onboarding:create:" + caller.length() + ":" + caller + key).query((rs,n) -> true).single();
                var previous = jdbc.sql("SELECT * FROM onboarding.workflows WHERE caller=:caller AND idempotency_key=:key")
                        .param("caller",caller).param("key",key).query(WorkflowStore::row).optional();
                if (previous.isPresent()) {
                    if (!previous.get().fingerprint().equals(fingerprint)) throw Errors.failure(Status.FAILED_PRECONDITION,"IDEMPOTENCY_CONFLICT");
                    return previous.get();
                }
                lockEmployee(request.getSourceSystem(),request.getSourceSubjectId(),request.getLoginIdentifier());
                var reservation=jdbc.sql("SELECT migration_id FROM onboarding.migration_employee_reservations WHERE (source_system=:source AND source_subject_id=:subject) OR login_identifier=:login")
                        .param("source",request.getSourceSystem()).param("subject",request.getSourceSubjectId())
                        .param("login",request.getLoginIdentifier()).query(UUID.class).list();
                if(reservation.stream().anyMatch(owner->!owner.equals(migration)))
                    throw Errors.failure(Status.ALREADY_EXISTS,"ONBOARDING_SUBJECT_OR_LOGIN_RESERVED");
                UUID id = ids.nextId();
                int inserted = jdbc.sql("""
                        INSERT INTO onboarding.workflows(id,caller,idempotency_key,fingerprint,request,legal_entity_id,
                            login_identifier,source_system,source_subject_id,state,event_sequence)
                        VALUES (:id,:caller,:key,:fingerprint,:request,:company,:login,:source,:subject,'PENDING',1)
                        ON CONFLICT (caller,idempotency_key) DO NOTHING
                        """).param("id",id).param("caller",caller).param("key",key).param("fingerprint",fingerprint)
                        .param("request",request.toByteArray()).param("company",UUID.fromString(request.getLegalEntityId()))
                        .param("login",request.getLoginIdentifier()).param("source",request.getSourceSystem())
                        .param("subject",request.getSourceSubjectId()).update();
                Row row = jdbc.sql("SELECT * FROM onboarding.workflows WHERE caller=:caller AND idempotency_key=:key")
                        .param("caller",caller).param("key",key).query(WorkflowStore::row).single();
                if (!row.fingerprint().equals(fingerprint)) throw Errors.failure(Status.FAILED_PRECONDITION,"IDEMPOTENCY_CONFLICT");
                if (inserted == 1) {
                    audit(row,"CREATED");
                    appendEvent(row,OnboardingEventType.ONBOARDING_EVENT_TYPE_CREATED);
                }
                return row;
            });
        } catch (DataIntegrityViolationException ex) {
            throw Errors.failure(Status.ALREADY_EXISTS,"ONBOARDING_SUBJECT_OR_LOGIN_EXISTS");
        }
    }
    void lockEmployee(String source,String subject,String login) {
        lockKeys(employeeKeys(source,subject,login));
    }
    void lockEmployees(String source,java.util.List<ua.obs.onboarding.api.v1.MigrationEmployee> employees) {
        lockKeys(employees.stream().flatMap(e->employeeKeys(source,e.getSourceSubjectId(),e.getLoginIdentifier())));
    }
    private static java.util.stream.Stream<String> employeeKeys(String source,String subject,String login) {
        return java.util.stream.Stream.of("employee:login:"+login,"employee:source:"+source.length()+":"+source+subject);
    }
    private void lockKeys(java.util.stream.Stream<String> keys) {
        keys.distinct().sorted().forEach(key->jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))")
                .param("key",key).query((rs,n)->true).single());
    }
    Row owned(String caller, UUID id) {
        return jdbc.sql("SELECT * FROM onboarding.workflows WHERE id=:id AND caller=:caller").param("id",id)
                .param("caller",caller).query(WorkflowStore::row).optional()
                .orElseThrow(() -> Errors.failure(Status.NOT_FOUND,"ONBOARDING_NOT_FOUND"));
    }
    Optional<Row> claim(String caller, UUID id, UUID worker) {
        return transaction.execute(tx -> {
            var claimed = jdbc.sql("""
                    UPDATE onboarding.workflows SET state='RUNNING',lease_owner=:worker,
                        lease_until=clock_timestamp()+interval '40 seconds',fencing_revision=fencing_revision+1,
                        failure_reason=NULL,updated_at=clock_timestamp(),event_sequence=event_sequence+1
                    WHERE id=:id AND caller=:caller AND state IN ('PENDING','RUNNING','RETRYABLE_FAILURE')
                        AND (lease_until IS NULL OR lease_until<=clock_timestamp()) RETURNING *
                    """).param("id",id).param("caller",caller).param("worker",worker).query(WorkflowStore::row).optional();
            claimed.ifPresent(row -> {
                audit(row,"CLAIMED");
                appendEvent(row,OnboardingEventType.ONBOARDING_EVENT_TYPE_RUNNING);
            });
            return claimed;
        });
    }
    Optional<Row> advance(Row claim, int step, UUID user, UUID profile, byte[] receipt, Instant expires) {
        return transaction.execute(tx -> {
            var result = jdbc.sql("""
                    UPDATE onboarding.workflows SET completed_step=:step,user_id=COALESCE(:user,user_id),
                        profile_id=COALESCE(:profile,profile_id),encrypted_receipt=COALESCE(:receipt,encrypted_receipt),
                        activation_expires_at=COALESCE(:expires,activation_expires_at),failure_reason=NULL,
                        state=CASE WHEN :step=5 THEN 'COMPLETED' ELSE 'RUNNING' END,
                        lease_owner=CASE WHEN :step=5 THEN NULL ELSE lease_owner END,
                        lease_until=CASE WHEN :step=5 THEN NULL ELSE clock_timestamp()+interval '40 seconds' END,
                        updated_at=clock_timestamp(),event_sequence=event_sequence+1
                    WHERE id=:id AND caller=:caller AND lease_owner=:worker AND fencing_revision=:fence
                        AND completed_step=:previous AND state='RUNNING' AND lease_until>clock_timestamp() RETURNING *
                    """).param("id",claim.id()).param("caller",claim.caller()).param("worker",claim.leaseOwner())
                    .param("fence",claim.fence()).param("previous",step-1).param("step",step)
                    .param("user",user,Types.OTHER).param("profile",profile,Types.OTHER)
                    .param("receipt",receipt,Types.BINARY).param("expires",expires == null ? null : expires.atOffset(java.time.ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE)
                    .query(WorkflowStore::row).optional();
            result.ifPresent(row -> {
                audit(row,"STEP_COMPLETED");
                appendEvent(row,step==5 ? OnboardingEventType.ONBOARDING_EVENT_TYPE_COMPLETED
                        : OnboardingEventType.ONBOARDING_EVENT_TYPE_STEP_COMPLETED);
            });
            return result;
        });
    }
    void failure(Row claim, String reason, boolean retryable) {
        transaction.executeWithoutResult(tx -> {
            var result = jdbc.sql("""
                    UPDATE onboarding.workflows SET state=:state,failure_reason=:reason,lease_owner=NULL,lease_until=NULL,
                        updated_at=clock_timestamp(),event_sequence=event_sequence+1
                    WHERE id=:id AND caller=:caller AND lease_owner=:worker AND fencing_revision=:fence
                        AND state='RUNNING' AND lease_until>clock_timestamp() RETURNING *
                    """).param("id",claim.id()).param("caller",claim.caller()).param("worker",claim.leaseOwner())
                    .param("fence",claim.fence()).param("state",retryable?"RETRYABLE_FAILURE":"REJECTED")
                    .param("reason",reason).query(WorkflowStore::row).optional();
            result.ifPresent(row -> {
                audit(row,retryable?"RETRYABLE_FAILURE":"REJECTED");
                appendEvent(row,retryable ? OnboardingEventType.ONBOARDING_EVENT_TYPE_RETRYABLE_FAILURE
                        : OnboardingEventType.ONBOARDING_EVENT_TYPE_REJECTED);
            });
        });
    }
    void receiptRead(Row row) { transaction.executeWithoutResult(tx -> audit(row,"RECEIPT_READ")); }
    void activationDelivered(Row row) {
        transaction.executeWithoutResult(tx -> {
            audit(row,"ACTIVATION_DELIVERED");
            centralAudit.success(ua.obs.onboarding.audit.AuditContext.workload(row.caller()),"ACTIVATION_DELIVERED","CREATE","ONBOARDING",row.id().toString(),null);
        });
    }
    boolean kafkaMode(UUID id) {
        return jdbc.sql("SELECT workflow_mode='KAFKA' FROM onboarding.workflows WHERE id=:id").param("id",id).query(Boolean.class).single();
    }
    void recordKafkaTransition(String caller,UUID id,OnboardingEventType type) {
        if(!org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive())
            throw new IllegalStateException("Kafka transition requires its business transaction");
        var row=jdbc.sql("UPDATE onboarding.workflows SET event_sequence=event_sequence+1,updated_at=clock_timestamp() WHERE id=:id AND caller=:caller RETURNING *")
                .param("id",id).param("caller",caller).query(WorkflowStore::row).single();
        audit(row,type==OnboardingEventType.ONBOARDING_EVENT_TYPE_RUNNING?"CLAIMED"
                :type==OnboardingEventType.ONBOARDING_EVENT_TYPE_REJECTED?"REJECTED":"STEP_COMPLETED");
        appendEvent(row,type);
    }
    private void appendEvent(Row row, OnboardingEventType type) {
        UUID eventId=ids.nextId();
        var event=OnboardingEvent.newBuilder().setSchemaVersion(1).setEventId(eventId.toString())
                .setOnboardingId(row.id().toString()).setEventSequence(row.eventSequence()).setEventType(type)
                .setState(OnboardingState.valueOf("ONBOARDING_STATE_"+row.state())).setLastCompletedStepValue(row.completedStep())
                .setLegalEntityId(row.company().toString()).setOccurredAt(InputValidation.timestamp(row.updatedAt()));
        if (row.user()!=null) event.setUserId(row.user().toString());
        if (row.profile()!=null) event.setProfileId(row.profile().toString());
        if (row.failure()!=null) event.setFailureReason(row.failure());
        jdbc.sql("""
                INSERT INTO onboarding.outbox_events(id,workflow_id,event_sequence,event_type,payload)
                VALUES (:id,:workflow,:sequence,:type,:payload)
                """).param("id",eventId).param("workflow",row.id()).param("sequence",row.eventSequence())
                .param("type",type.name()).param("payload",OnboardingEventCodec.encode(event.build())).update();
    }
    private void audit(Row row, String action) {
        jdbc.sql("""
                INSERT INTO onboarding.audit_events(id,workflow_id,caller,operation,completed_step,fencing_revision)
                VALUES (:id,:workflow,:caller,:action,:step,:fence)
                """).param("id",ids.nextId()).param("workflow",row.id()).param("caller",row.caller())
                .param("action",action).param("step",row.completedStep()).param("fence",row.fence()).update();
        if (!action.equals("RECEIPT_READ")) {
            String eventAction = switch (action) {
                case "CREATED" -> "ONBOARDING_CREATED";
                case "CLAIMED" -> "ONBOARDING_STARTED";
                case "STEP_COMPLETED" -> row.state().equals("COMPLETED") ? "ONBOARDING_COMPLETED" : "ONBOARDING_STEP_COMPLETED";
                case "REJECTED" -> "ONBOARDING_REJECTED";
                default -> "ONBOARDING_RETRYABLE_FAILURE";
            };
            boolean rejected = action.equals("REJECTED"); boolean failed = action.equals("RETRYABLE_FAILURE");
            centralAudit.outcome(AuditContext.workload(row.caller()).withClient(row.company()), eventAction,
                    action.equals("CREATED") ? "CREATE" : "UPDATE", "ONBOARDING", row.id().toString(), row.eventSequence(),
                    rejected ? "DENIED" : failed ? "FAILED" : "SUCCESS", rejected || failed ? row.failure() : null);
        }
    }
    private static Row row(ResultSet rs,int number) throws SQLException {
        return new Row(rs.getObject("id",UUID.class),rs.getString("caller"),rs.getString("fingerprint"),rs.getBytes("request"),
                rs.getObject("legal_entity_id",UUID.class),rs.getObject("user_id",UUID.class),rs.getObject("profile_id",UUID.class),
                rs.getString("state"),rs.getInt("completed_step"),rs.getLong("fencing_revision"),rs.getObject("lease_owner",UUID.class),
                nullableInstant(rs,"lease_until"),rs.getBytes("encrypted_receipt"),nullableInstant(rs,"activation_expires_at"),
                rs.getString("failure_reason"),rs.getTimestamp("created_at").toInstant(),rs.getTimestamp("updated_at").toInstant(),
                rs.getLong("event_sequence"));
    }
    private static Instant nullableInstant(ResultSet rs,String field) throws SQLException {
        var timestamp=rs.getTimestamp(field); return timestamp==null?null:timestamp.toInstant();
    }
}
