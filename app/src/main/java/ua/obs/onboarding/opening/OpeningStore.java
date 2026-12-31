package ua.obs.onboarding.opening;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ua.obs.onboarding.network.ClientIpResolver;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.UUID;
import java.util.function.Consumer;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.obs.onboarding.audit.AuditContext;
import ua.obs.onboarding.audit.AuditTrail;
import ua.obs.onboarding.opening.OpeningModels.*;
import ua.obs.onboarding.opening.OpeningProvider.*;

/** Local durable transitions only. Provider requests are reserved under a lock and run after commit. */
@Repository
public class OpeningStore {
    record App(UUID id, UUID actor, State state, long revision, byte[] payload, UUID active, int attempts,
            Instant lockedUntil, Instant updated) {}
    record Session(UUID id, UUID app, long revision, byte[] challenge, UUID active, boolean verified, boolean revoked, Instant expires) {}
    record Auth(App app, Session session, ApplicationData data, Challenge challenge) {}
    record Issued(UUID sessionId, String token, Instant expiresAt) { @Override public String toString() { return "Issued[REDACTED]"; } }
    record Completion(String token, Instant expiresAt, ApplicationView application) { @Override public String toString() { return "OpeningCompletion[REDACTED]"; } }
    record Reserved(UUID id, Auth auth, OperationRequest request, Completion response) {}
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final OpeningCrypto crypto;
    private final OpeningProperties properties;
    private final AuditTrail audit;
    private final Clock clock;
    private final OpeningSmsLimits sms;
    private static final Logger LOG = LoggerFactory.getLogger(OpeningStore.class);
    public OpeningStore(JdbcClient jdbc, PlatformTransactionManager manager, OpeningCrypto crypto,
            OpeningProperties properties, AuditTrail audit, Clock clock, OpeningSmsLimits sms) {
        this.sms=sms;
        this.jdbc=jdbc; this.crypto=crypto; this.properties=properties; this.audit=audit; this.clock=clock;
        tx=new TransactionTemplate(manager); tx.setTimeout(5);
    }
    Issued createSession(StartSession input, String key, String clientIp) {
        String applicant=crypto.index("applicant:"+input.phone()+":"+input.edrpou());
        String keyHash=crypto.index("session-key:"+key), fingerprint=crypto.index("request-fingerprint:"+crypto.fingerprint(input));
        return tx.execute(status -> {
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))").param("key", "opening:phone:"+crypto.index(input.phone()))
                .query((rs,n)->true).single();
            var previous=jdbc.sql("SELECT fingerprint,encrypted_response FROM onboarding.opening_session_receipts WHERE applicant_index=:app AND idempotency_key=:key")
                .param("app",applicant).param("key",keyHash).query((rs,n)-> {
                    if (!rs.getString("fingerprint").equals(fingerprint)) throw OpeningException.conflict("IDEMPOTENCY_CONFLICT");
                    return crypto.decrypt(rs.getBytes("encrypted_response"),"session-receipt:"+applicant+":"+keyHash,Issued.class);
                }).optional();
            if (previous.isPresent()) {
                Issued issued=previous.get();
                Session old=jdbc.sql("SELECT * FROM onboarding.opening_sessions WHERE id=:id").param("id",issued.sessionId()).query(OpeningStore::session).single();
                if (old.verified() || old.revoked() || !old.expires().isAfter(clock.instant())) throw OpeningException.conflict("SESSION_CHALLENGE_FINISHED");
                return issued;
            }
            String phone=crypto.index(input.phone()), address=crypto.index("sms-address:"+ClientIpResolver.rateSubject(clientIp)), total=crypto.index("sms-total");
            // Always in this order, so that parallel requests cannot wait for each other in a circle.
            rateLimit(phone,60,3,"OTP_RATE_LIMITED"); rateLimit(phone,3600,5,"OTP_RATE_LIMITED"); rateLimit(phone,86400,10,"OTP_RATE_LIMITED");
            rateLimit(address,3600,sms.addressPerHour(),"SMS_SENDER_LIMITED"); rateLimit(address,86400,sms.addressPerDay(),"SMS_SENDER_LIMITED");
            rateLimit(total,3600,sms.totalPerHour(),"SMS_TOTAL_LIMITED"); rateLimit(total,86400,sms.totalPerDay(),"SMS_TOTAL_LIMITED");
            App app=jdbc.sql("SELECT * FROM onboarding.opening_applications WHERE applicant_index=:idx FOR UPDATE").param("idx",applicant)
                .query(OpeningStore::app).optional().orElse(null);
            if (app == null) {
                UUID id=AuditContext.newId();
                ApplicationData data=new ApplicationData(input.phone(),input.edrpou(),null,null,null,null,0,false,null,null,
                    null,null,null,null,null,null,null,null,null,null);
                app=jdbc.sql("INSERT INTO onboarding.opening_applications(id,applicant_index,actor_id,state,encrypted_payload) VALUES (:id,:idx,:actor,'OTP_PENDING',:payload) RETURNING *")
                    .param("id",id).param("idx",applicant).param("actor",AuditContext.newId())
                    .param("payload",crypto.encrypt(data,"application:"+id)).query(OpeningStore::app).single();
                audit(app,"OPENING_APPLICATION_CREATED");
            }
            if (app.lockedUntil()!=null && app.lockedUntil().isAfter(clock.instant())) throw new OpeningException(HttpStatus.TOO_MANY_REQUESTS,"OTP_LOCKED");
            UUID session=AuditContext.newId(); String token=crypto.token(); Instant expires=clock.instant().plus(properties.sessionLifetime());
            Challenge challenge=new Challenge(input.phone(),input.edrpou(),null,clock.instant().plus(properties.otpLifetime()));
            jdbc.sql("INSERT INTO onboarding.opening_sessions(id,application_id,token_hash,expires_at,encrypted_challenge) VALUES (:id,:app,:hash,:expires,:challenge)")
                .param("id",session).param("app",app.id()).param("hash",OpeningCrypto.tokenHash(token)).param("expires",expires.atOffset(ZoneOffset.UTC))
                .param("challenge",crypto.encrypt(challenge,"challenge:"+session)).update();
            Issued issued=new Issued(session,token,expires);
            jdbc.sql("INSERT INTO onboarding.opening_session_receipts(applicant_index,idempotency_key,fingerprint,encrypted_response) VALUES (:app,:key,:fp,:payload)")
                .param("app",applicant).param("key",keyHash).param("fp",fingerprint)
                .param("payload",crypto.encrypt(issued,"session-receipt:"+applicant+":"+keyHash)).update();
            audit(app,"OPENING_SESSION_CREATED");
            return issued;
        });
    }
    /** A refusal rolls the count back, so it stays at the limit until the window ends. */
    private void rateLimit(String subject,int seconds,int limit,String code) {
        Integer attempts=jdbc.sql("""
            INSERT INTO onboarding.opening_phone_limits(phone_index,window_seconds,window_start,attempts)
            VALUES (:phone,:seconds,clock_timestamp(),1)
            ON CONFLICT (phone_index,window_seconds) DO UPDATE SET
              attempts=CASE WHEN onboarding.opening_phone_limits.window_start+(:seconds * interval '1 second')<=clock_timestamp()
                THEN 1 ELSE onboarding.opening_phone_limits.attempts+1 END,
              window_start=CASE WHEN onboarding.opening_phone_limits.window_start+(:seconds * interval '1 second')<=clock_timestamp()
                THEN clock_timestamp() ELSE onboarding.opening_phone_limits.window_start END
            RETURNING attempts
            """).param("phone",subject).param("seconds",seconds).query(Integer.class).single();
        if (attempts>limit) {
            // The bank should look at this one: either a campaign needs higher limits or somebody is abusing the form.
            if (code.equals("SMS_TOTAL_LIMITED")) LOG.error("Account opening reached its total SMS limit: {} in {} seconds",limit,seconds);
            throw new OpeningException(HttpStatus.TOO_MANY_REQUESTS,code);
        }
    }
    Auth auth(String token, boolean verified) { return auth(token,verified,false); }
    private Auth auth(String token,boolean verified,boolean lock) {
        if (token==null || !token.matches("[A-Za-z0-9_-]{43}")) throw unauthorized();
        Session session=jdbc.sql("SELECT * FROM onboarding.opening_sessions WHERE token_hash=:hash"+(lock?" FOR UPDATE":""))
            .param("hash",OpeningCrypto.tokenHash(token)).query(OpeningStore::session).optional().orElseThrow(OpeningStore::unauthorized);
        if (session.revoked() || !session.expires().isAfter(clock.instant()) || (verified && !session.verified())) throw unauthorized();
        App app=jdbc.sql("SELECT * FROM onboarding.opening_applications WHERE id=:id"+(lock?" FOR UPDATE":""))
            .param("id",session.app()).query(OpeningStore::app).single();
        return new Auth(app,session,crypto.decrypt(app.payload(),"application:"+app.id(),ApplicationData.class),
            crypto.decrypt(session.challenge(),"challenge:"+session.id(),Challenge.class));
    }
    private static OpeningException unauthorized() { return new OpeningException(HttpStatus.UNAUTHORIZED,"APPLICANT_SESSION_REQUIRED"); }
    ApplicationView view(Auth a) {
        if (!a.session().verified()) return new ApplicationView(a.session().id(),a.session().revision(),State.OTP_PENDING,
            a.challenge().phone(),a.challenge().edrpou(),null,null,null,null,java.util.List.of(),java.util.List.of(),null,null,
            activeName(a.session().active()),a.session().expires().minus(properties.sessionLifetime()));
        return view(a.app(),a.data());
    }
    private ApplicationView view(App a,ApplicationData d) {
        return new ApplicationView(a.id(),a.revision(),a.state(),d.phone(),d.edrpou(),d.selection(),d.questionnaire(),d.identity(),d.signing(),
            d.documents().stream().map(doc->new DocumentView(doc.id(),doc.name(),doc.contentType(),doc.sha256(),doc.source(),Base64.getDecoder().decode(doc.contentBase64()).length)).toList(),
            d.accounts(),d.corporateId(),d.failureCode(),activeName(a.active()),a.updated());
    }
    private String activeName(UUID active) {
        return active==null?null:jdbc.sql("SELECT operation FROM onboarding.opening_operations WHERE id=:id").param("id",active).query(String.class).single();
    }
    ApplicationView mutate(String token,long revision,String key,String action,Object input,Consumer<OpeningDraft> mutation) {
        return tx.execute(status -> {
            Auth a=auth(token,true,true);
            String fp=crypto.index("request-fingerprint:"+crypto.fingerprint(input)); var existing=receipt(a,key,fp);
            if (existing!=null) return existing.response().application();
            requireRevision(a.app().revision(),revision); requireIdle(a.app().active());
            if (a.app().state()!=State.DRAFT && a.app().state()!=State.NEEDS_CORRECTION && a.app().state()!=State.IDENTITY_VERIFIED && a.app().state()!=State.DOCUMENTS_READY) throw OpeningException.conflict("APPLICATION_NOT_EDITABLE");
            OpeningDraft draft=new OpeningDraft(a.data()); mutation.accept(draft);
            State next=State.DRAFT;
            if (action.equals("OPENING_DOCUMENT_UPLOADED") && draft.identityProof!=null) {
                draft.documents=draft.documents.stream().filter(doc->"APPLICANT".equals(doc.source())).toList();
                draft.signing=null; draft.signingProof=null; draft.signedSnapshotHash=null; next=State.IDENTITY_VERIFIED;
            } else draft.invalidate();
            App changed=update(a.app(),next,draft.data(),null);
            ApplicationView response=view(changed,draft.data());
            insertReceipt(UUID.randomUUID(),a,key,fp,action,changed.revision(),null,new Completion(null,a.session().expires(),response));
            audit(changed,action); return response;
        });
    }
    Reserved reserve(String token,long revision,String key,Operation operation,String code) {
        boolean otp=operation==Operation.SEND_OTP||operation==Operation.VERIFY_OTP;
        return tx.execute(status -> {
            Auth a=auth(token,!otp,true); String fp=crypto.index("request-fingerprint:"+crypto.fingerprint(java.util.List.of(operation.name(),revision,code==null?"":code)));
            var previous=receipt(a,key,fp); if(previous!=null) return previous;
            requireRevision(otp?a.session().revision():a.app().revision(),revision);
            requireIdle(otp?a.session().active():a.app().active());
            if (otp) {
                if (a.session().verified()) throw OpeningException.conflict("OTP_ALREADY_VERIFIED");
                if (a.app().lockedUntil()!=null && a.app().lockedUntil().isAfter(clock.instant())) throw new OpeningException(HttpStatus.TOO_MANY_REQUESTS,"OTP_LOCKED");
                if (!a.challenge().expiresAt().isAfter(clock.instant())) throw OpeningException.conflict("OTP_EXPIRED");
                if (operation==Operation.SEND_OTP && a.challenge().reference()!=null) throw OpeningException.conflict("OTP_ALREADY_SENT");
                if (operation==Operation.VERIFY_OTP && a.challenge().reference()==null) throw OpeningException.conflict("OTP_NOT_SENT");
                if (operation==Operation.VERIFY_OTP) {
                    int attempts=(a.app().lockedUntil()!=null && !a.app().lockedUntil().isAfter(clock.instant()))?1:a.app().attempts()+1;
                    jdbc.sql("UPDATE onboarding.opening_applications SET otp_attempts=:attempts,otp_locked_until=CASE WHEN :attempts>=:maximum THEN clock_timestamp()+interval '15 minutes' ELSE NULL END WHERE id=:id")
                        .param("attempts",attempts).param("maximum",properties.otpMaximumAttempts()).param("id",a.app().id()).update();
                }
            } else OpeningRules.allowed(a.app().state(),operation,a.data(),clock);
            UUID id=UUID.randomUUID(); long claimed=(otp?a.session().revision():a.app().revision())+1;
            ApplicationData data=otp?new ApplicationData(a.challenge().phone(),a.challenge().edrpou(),null,null,null,a.challenge().expiresAt(),0,false,
                null,null,null,null,null,null,null,null,null,null,null,null):a.data();
            OperationRequest request=new OperationRequest(id,a.app().id(),claimed,operation,"opening:"+id,
                OpeningRules.snapshot(crypto,data),data,reference(operation,a),code);
            insertReceipt(id,a,key,fp,operation.name(),claimed,request,null);
            if(otp) jdbc.sql("UPDATE onboarding.opening_sessions SET revision=:rev,active_operation=:operation WHERE id=:id")
                .param("rev",claimed).param("operation",id).param("id",a.session().id()).update();
            else jdbc.sql("UPDATE onboarding.opening_applications SET revision=:rev,active_operation=:operation,updated_at=clock_timestamp() WHERE id=:id")
                .param("rev",claimed).param("operation",id).param("id",a.app().id()).update();
            audit(a.app(),"OPENING_OPERATION_RESERVED");
            return new Reserved(id,a,request,null);
        });
    }
    private String reference(Operation operation,Auth a) {
        return switch(operation) {
            case VERIFY_OTP -> a.challenge().reference();
            case POLL_IDENTITY -> a.data().identity().reference();
            case POLL_SIGNING -> a.data().signing().reference();
            case POLL_REVIEW, OPEN_ACCOUNTS -> a.data().reviewReference();
            case POLL_ACCOUNTS -> a.data().openingReference();
            default -> null;
        };
    }
    private Reserved receipt(Auth a,String key,String fingerprint) {
        return jdbc.sql("SELECT * FROM onboarding.opening_operations WHERE session_id=:session AND idempotency_key=:key")
            .param("session",a.session().id()).param("key",crypto.index(key)).query((rs,n)-> {
                if (!rs.getString("fingerprint").equals(fingerprint)) throw OpeningException.conflict("IDEMPOTENCY_CONFLICT");
                UUID id=rs.getObject("id",UUID.class); byte[] request=rs.getBytes("encrypted_request"),response=rs.getBytes("encrypted_response");
                return new Reserved(id,a,request==null?null:crypto.decrypt(request,"operation-request:"+id,OperationRequest.class),
                    response==null?null:crypto.decrypt(response,"operation-response:"+id,Completion.class));
            }).optional().orElse(null);
    }
    private void insertReceipt(UUID id,Auth a,String key,String fingerprint,String operation,long revision,OperationRequest request,Completion response) {
        jdbc.sql("INSERT INTO onboarding.opening_operations(id,application_id,session_id,idempotency_key,fingerprint,operation,claim_revision,encrypted_request,encrypted_response,completed_at) VALUES (:id,:app,:session,:key,:fp,:op,:rev,:request,:response,:completed)")
            .param("id",id).param("app",a.app().id()).param("session",a.session().id()).param("key",crypto.index(key)).param("fp",fingerprint)
            .param("op",operation).param("rev",revision).param("request",request==null?null:crypto.encrypt(request,"operation-request:"+id),java.sql.Types.BINARY)
            .param("response",response==null?null:crypto.encrypt(response,"operation-response:"+id),java.sql.Types.BINARY)
            .param("completed",response==null?null:clock.instant().atOffset(ZoneOffset.UTC),java.sql.Types.TIMESTAMP_WITH_TIMEZONE).update();
    }
    Completion complete(String token,Reserved reserved,ProviderResult result) {
        return tx.execute(status -> {
            boolean otp=reserved.request().operation()==Operation.SEND_OTP||reserved.request().operation()==Operation.VERIFY_OTP;
            Auth a=token==null?systemAuth(reserved.auth().session().id(),true):auth(token,!otp,true); UUID active=otp?a.session().active():a.app().active(); long revision=otp?a.session().revision():a.app().revision();
            var existing=jdbc.sql("SELECT encrypted_response FROM onboarding.opening_operations WHERE id=:id").param("id",reserved.id())
                .query((rs,n)->java.util.Optional.ofNullable(rs.getBytes(1))).single().orElse(null);
            if(existing!=null) return crypto.decrypt(existing,"operation-response:"+reserved.id(),Completion.class);
            if(!reserved.id().equals(active)||revision!=reserved.request().revision()) throw OpeningException.conflict("STALE_PROVIDER_RESULT");
            OpeningRules.validate(reserved.request(),result,properties,clock);
            OpeningDraft draft=new OpeningDraft(a.data()); State next=a.app().state(); String rotatedToken=null;
            if(otp) {
                Challenge challenge=a.challenge(); boolean verified=result.operation()==Operation.VERIFY_OTP&&result.status()==Status.VERIFIED;
                if(result.operation()==Operation.SEND_OTP) challenge=new Challenge(challenge.phone(),challenge.edrpou(),result.reference(),challenge.expiresAt());
                rotatedToken=verified?crypto.token():null;
                jdbc.sql("UPDATE onboarding.opening_sessions SET verified=:verified,token_hash=COALESCE(:hash,token_hash),active_operation=NULL,encrypted_challenge=:challenge WHERE id=:id AND revision=:rev AND active_operation=:op")
                    .param("verified",verified).param("hash",rotatedToken==null?null:OpeningCrypto.tokenHash(rotatedToken),java.sql.Types.VARCHAR).param("challenge",crypto.encrypt(challenge,"challenge:"+a.session().id())).param("id",a.session().id())
                    .param("rev",revision).param("op",reserved.id()).update();
                if(verified) {
                    draft.phoneVerified=true; draft.failureCode=null;
                    if(next==State.OTP_PENDING) next=State.DRAFT;
                    if (!a.data().phoneVerified() || a.app().state()==State.OTP_PENDING) update(a.app(),next,draft.data(),a.app().active());
                    jdbc.sql("UPDATE onboarding.opening_applications SET otp_attempts=0,otp_locked_until=NULL WHERE id=:id").param("id",a.app().id()).update();
                }
            } else {
                next=OpeningRules.apply(draft,next,reserved.request(),result);
                update(a.app(),next,draft.data(),null);
            }
            Auth finished=token==null?systemAuth(reserved.auth().session().id(),false):auth(rotatedToken==null?token:rotatedToken,false,false); ApplicationView response=view(finished);
            if(result.status()==Status.INVALID_OTP) response=new ApplicationView(response.id(),response.revision(),response.state(),response.phone(),response.edrpou(),
                response.selection(),response.questionnaire(),response.identity(),response.signing(),response.documents(),response.accounts(),response.corporateId(),"INVALID_OTP",response.activeOperation(),response.updatedAt());
            Completion completion=new Completion(rotatedToken,finished.session().expires(),response);
            jdbc.sql("UPDATE onboarding.opening_operations SET encrypted_response=:response,completed_at=clock_timestamp() WHERE id=:id AND encrypted_response IS NULL")
                .param("response",crypto.encrypt(completion,"operation-response:"+reserved.id())).param("id",reserved.id()).update();
            if(result.status()==Status.INVALID_OTP) {
                var anonymous=AuditContext.anonymous("WEB");
                var context=new AuditContext(anonymous.actorType(),finished.app().actor().toString(),anonymous.channel(),null,null,null,null,null,null,null);
                audit.outcome(context,"OPENING_PHONE_VERIFICATION","UPDATE","ACCOUNT_OPENING",finished.app().id().toString(),finished.app().revision(),"DENIED","INVALID_OTP");
            } else audit(finished.app(),otp?"OPENING_PHONE_CHALLENGE_UPDATED":"OPENING_PROVIDER_RESULT_APPLIED",token==null);
            return completion;
        });
    }
    private Auth systemAuth(UUID sessionId,boolean lock) {
        Session session=jdbc.sql("SELECT * FROM onboarding.opening_sessions WHERE id=:id").param("id",sessionId).query(OpeningStore::session).single();
        App app=jdbc.sql("SELECT * FROM onboarding.opening_applications WHERE id=:id"+(lock?" FOR UPDATE":"")).param("id",session.app()).query(OpeningStore::app).single();
        return new Auth(app,session,crypto.decrypt(app.payload(),"application:"+app.id(),ApplicationData.class),crypto.decrypt(session.challenge(),"challenge:"+session.id(),Challenge.class));
    }
    Reserved recover(String token) {
        Auth owner=auth(token,true);
        if(owner.app().active()==null) return null;
        return pending(owner.app().active(),owner);
    }
    private Reserved pending(UUID id,Auth auth) {
        return jdbc.sql("SELECT encrypted_request FROM onboarding.opening_operations WHERE id=:id AND encrypted_response IS NULL")
            .param("id",id).query((rs,n)->new Reserved(id,auth,crypto.decrypt(rs.getBytes(1),"operation-request:"+id,OperationRequest.class),null)).optional().orElse(null);
    }
    public java.util.List<UUID> recoverableApplications(int limit) {
        return jdbc.sql("SELECT id FROM onboarding.opening_applications WHERE active_operation IS NOT NULL OR state IN ('UNDER_REVIEW','APPROVED','OPENING') ORDER BY updated_at LIMIT :limit")
            .param("limit",Math.max(1,Math.min(limit,100))).query(UUID.class).list();
    }
    Reserved backgroundReserve(UUID applicationId) {
        return tx.execute(status -> {
            App app=jdbc.sql("SELECT * FROM onboarding.opening_applications WHERE id=:id FOR UPDATE").param("id",applicationId).query(OpeningStore::app).single();
            if(app.active()!=null) {
                jdbc.sql("UPDATE onboarding.opening_applications SET updated_at=clock_timestamp() WHERE id=:id").param("id",app.id()).update();
                UUID session=jdbc.sql("SELECT session_id FROM onboarding.opening_operations WHERE id=:id").param("id",app.active()).query(UUID.class).single();
                return pending(app.active(),systemAuth(session,false));
            }
            Operation operation=switch(app.state()) { case UNDER_REVIEW -> Operation.POLL_REVIEW; case APPROVED -> Operation.OPEN_ACCOUNTS; case OPENING -> Operation.POLL_ACCOUNTS; default -> null; };
            if(operation==null) return null;
            UUID session=jdbc.sql("SELECT id FROM onboarding.opening_sessions WHERE application_id=:app AND verified=true ORDER BY created_at DESC LIMIT 1").param("app",applicationId).query(UUID.class).single();
            Auth auth=systemAuth(session,false); OpeningRules.allowed(app.state(),operation,auth.data(),clock);
            UUID id=UUID.randomUUID(); long revision=app.revision()+1;
            OperationRequest request=new OperationRequest(id,app.id(),revision,operation,"opening:"+id,OpeningRules.snapshot(crypto,auth.data()),auth.data(),reference(operation,auth),null);
            insertReceipt(id,auth,"background:"+operation+":"+app.revision(),crypto.index("background:"+id),operation.name(),revision,request,null);
            jdbc.sql("UPDATE onboarding.opening_applications SET active_operation=:operation,revision=:revision,updated_at=clock_timestamp() WHERE id=:id AND revision=:prior")
                .param("operation",id).param("revision",revision).param("id",app.id()).param("prior",app.revision()).update();
            audit(app,"OPENING_OPERATION_RESERVED",true);
            return new Reserved(id,auth,request,null);
        });
    }
    private App update(App current,State state,ApplicationData data,UUID active) {
        return jdbc.sql("UPDATE onboarding.opening_applications SET state=:state,revision=revision+1,encrypted_payload=:payload,active_operation=:active,updated_at=clock_timestamp() WHERE id=:id AND revision=:rev RETURNING *")
            .param("state",state.name()).param("payload",crypto.encrypt(data,"application:"+current.id())).param("active",active,java.sql.Types.OTHER)
            .param("id",current.id()).param("rev",current.revision()).query(OpeningStore::app).optional().orElseThrow(()->OpeningException.conflict("REVISION_CONFLICT"));
    }
    private void audit(App app,String action) { audit(app,action,false); }
    private void audit(App app,String action,boolean system) {
        var anonymous=AuditContext.anonymous("WEB");
        var context=new AuditContext(anonymous.actorType(),app.actor().toString(),anonymous.channel(),null,null,null,null,null,null,null);
        audit.success(system?AuditContext.system("account-opening-recovery"):context,action,"UPDATE","ACCOUNT_OPENING",app.id().toString(),app.revision());
    }
    private static void requireRevision(long actual,long expected) { if(actual!=expected) throw OpeningException.conflict("REVISION_CONFLICT"); }
    private static void requireIdle(UUID active) { if(active!=null) throw OpeningException.conflict("OPERATION_IN_PROGRESS"); }
    private static App app(ResultSet rs,int n) throws SQLException {
        return new App(rs.getObject("id",UUID.class),rs.getObject("actor_id",UUID.class),State.valueOf(rs.getString("state")),rs.getLong("revision"),rs.getBytes("encrypted_payload"),
            rs.getObject("active_operation",UUID.class),rs.getInt("otp_attempts"),instant(rs,"otp_locked_until"),instant(rs,"updated_at"));
    }
    private static Session session(ResultSet rs,int n) throws SQLException {
        return new Session(rs.getObject("id",UUID.class),rs.getObject("application_id",UUID.class),rs.getLong("revision"),rs.getBytes("encrypted_challenge"),
            rs.getObject("active_operation",UUID.class),rs.getBoolean("verified"),rs.getBoolean("revoked"),instant(rs,"expires_at"));
    }
    private static Instant instant(ResultSet rs,String column) throws SQLException { var timestamp=rs.getTimestamp(column); return timestamp==null?null:timestamp.toInstant(); }
}
