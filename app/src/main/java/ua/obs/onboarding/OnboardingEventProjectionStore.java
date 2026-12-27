package ua.obs.onboarding;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Types;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import ua.obs.onboarding.api.v1.OnboardingEvent;

/** Durable inbox and snapshot projection are committed in one short local transaction. */
@Repository
class OnboardingEventProjectionStore {
    private final JdbcClient jdbc;
    private final TransactionTemplate transaction;
    private final String consumerName;

    OnboardingEventProjectionStore(JdbcClient jdbc, PlatformTransactionManager manager) {
        this(jdbc, manager, "obs-onboarding-projection-v1");
    }

    @Autowired
    OnboardingEventProjectionStore(JdbcClient jdbc, PlatformTransactionManager manager,
            @Value("${onboarding.events.consumer-group:obs-onboarding-projection-v1}") String consumerName) {
        if (consumerName == null || !consumerName.matches("[A-Za-z0-9._-]{1,255}"))
            throw new IllegalArgumentException("Invalid onboarding event consumer group");
        this.jdbc = jdbc; this.consumerName = consumerName; this.transaction = new TransactionTemplate(manager);
        transaction.setTimeout(5);
        // Even a caller with an ambient transaction must observe the DB commit before acknowledging Kafka.
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    boolean apply(OnboardingEvent event) {
        OnboardingEventValidation.validate(event);
        String fingerprint = fingerprint(event);
        UUID workflow = UUID.fromString(event.getOnboardingId());
        try {
            return Boolean.TRUE.equals(transaction.execute(status -> {
                int inserted = jdbc.sql("""
                        INSERT INTO onboarding.processed_events(consumer_name,event_id,workflow_id,event_sequence,payload_fingerprint)
                        VALUES (:consumer,:event,:workflow,:sequence,:fingerprint)
                        ON CONFLICT (consumer_name,event_id) DO NOTHING
                        """).param("consumer",consumerName).param("event",UUID.fromString(event.getEventId()))
                        .param("workflow",workflow).param("sequence",event.getEventSequence()).param("fingerprint",fingerprint).update();
                if (inserted == 0) {
                    String previous = jdbc.sql("""
                            SELECT payload_fingerprint FROM onboarding.processed_events WHERE consumer_name=:consumer AND event_id=:event
                            """).param("consumer",consumerName).param("event",UUID.fromString(event.getEventId())).query(String.class).single();
                    if (!previous.equals(fingerprint)) throw new IllegalStateException("Conflicting onboarding event identity");
                    return false;
                }
                jdbc.sql("""
                        INSERT INTO onboarding.event_projection(workflow_id,last_sequence,state,completed_step,legal_entity_id,
                            user_id,profile_id,failure_reason,occurred_at)
                        VALUES (:workflow,:sequence,:state,:step,:company,:user,:profile,:failure,:occurred)
                        ON CONFLICT (workflow_id) DO UPDATE SET last_sequence=EXCLUDED.last_sequence,state=EXCLUDED.state,
                            completed_step=EXCLUDED.completed_step,legal_entity_id=EXCLUDED.legal_entity_id,
                            user_id=EXCLUDED.user_id,profile_id=EXCLUDED.profile_id,failure_reason=EXCLUDED.failure_reason,
                            occurred_at=EXCLUDED.occurred_at,updated_at=clock_timestamp()
                        WHERE onboarding.event_projection.last_sequence < EXCLUDED.last_sequence
                        """).param("workflow",workflow).param("sequence",event.getEventSequence())
                        .param("state",event.getState().name().substring("ONBOARDING_STATE_".length()))
                        .param("step",event.getLastCompletedStepValue()).param("company",UUID.fromString(event.getLegalEntityId()))
                        .param("user",optionalId(event.getUserId()),Types.OTHER).param("profile",optionalId(event.getProfileId()),Types.OTHER)
                        .param("failure",event.getFailureReason().isEmpty() ? null : event.getFailureReason(),Types.VARCHAR)
                        .param("occurred",OnboardingEventValidation.occurredAt(event).atOffset(ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE).update();
                return true;
            }));
        } catch (DataIntegrityViolationException ex) {
            // A reused workflow sequence with another event ID is a producer contract violation, never a duplicate.
            throw new IllegalStateException("Conflicting onboarding event identity");
        }
    }

    private static UUID optionalId(String value) { return value.isEmpty() ? null : UUID.fromString(value); }
    private static String fingerprint(OnboardingEvent event) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(event.toByteArray())); }
        catch (NoSuchAlgorithmException ex) { throw new IllegalStateException("SHA-256 unavailable"); }
    }
}
