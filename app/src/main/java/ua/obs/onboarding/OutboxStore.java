package ua.obs.onboarding;

import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Local transactions claim and acknowledge rows; Kafka I/O happens outside them. */
@Repository
class OutboxStore {
    private final JdbcClient jdbc;
    private final OutboxProperties properties;
    private final TransactionTemplate transaction;

    OutboxStore(JdbcClient jdbc, PlatformTransactionManager manager, OutboxProperties properties) {
        this.jdbc = jdbc;
        this.properties = properties;
        transaction = new TransactionTemplate(manager);
        transaction.setTimeout(5);
    }

    record Event(UUID id, UUID workflowId, long eventSequence, String eventType, String payload,
                 int attempts, UUID leaseOwner) {
        @Override public String toString() { return "OutboxEvent[id=" + id + ", payload=REDACTED]"; }
    }

    Optional<Event> claim() {
        return transaction.execute(tx -> jdbc.sql("""
                WITH candidate AS (
                    SELECT e.id FROM onboarding.outbox_events e
                    WHERE ((e.state='PENDING' AND e.available_at<=clock_timestamp())
                        OR (e.state='LEASED' AND e.lease_until<=clock_timestamp()))
                        AND NOT EXISTS (
                            SELECT 1 FROM onboarding.outbox_events previous
                            WHERE previous.workflow_id=e.workflow_id
                                AND previous.event_sequence<e.event_sequence AND previous.state<>'PUBLISHED'
                        )
                    ORDER BY e.available_at,e.created_at,e.id
                    FOR UPDATE OF e SKIP LOCKED LIMIT 1
                )
                UPDATE onboarding.outbox_events e
                SET state='LEASED',lease_owner=:owner,
                    lease_until=clock_timestamp()+:lease * interval '1 millisecond',
                    attempts=CASE WHEN attempts<2147483647 THEN attempts+1 ELSE attempts END
                FROM candidate WHERE e.id=candidate.id
                RETURNING e.*
                """).param("owner", UUID.randomUUID()).param("lease", properties.leaseDuration().toMillis())
                .query((rs, n) -> new Event(rs.getObject("id", UUID.class), rs.getObject("workflow_id", UUID.class),
                        rs.getLong("event_sequence"), rs.getString("event_type"), rs.getString("payload"),
                        rs.getInt("attempts"), rs.getObject("lease_owner", UUID.class))).optional());
    }

    boolean published(Event event) {
        return transaction.execute(tx -> jdbc.sql("""
                UPDATE onboarding.outbox_events SET state='PUBLISHED',published_at=clock_timestamp(),
                    lease_owner=NULL,lease_until=NULL
                WHERE id=:id AND state='LEASED' AND lease_owner=:owner AND lease_until>clock_timestamp()
                """).param("id", event.id()).param("owner", event.leaseOwner()).update() == 1);
    }

    boolean retry(Event event) {
        return transaction.execute(tx -> jdbc.sql("""
                UPDATE onboarding.outbox_events SET state='PENDING',lease_owner=NULL,lease_until=NULL,
                    available_at=clock_timestamp()+:delay * interval '1 millisecond'
                WHERE id=:id AND state='LEASED' AND lease_owner=:owner AND lease_until>clock_timestamp()
                """).param("id", event.id()).param("owner", event.leaseOwner())
                .param("delay", retryDelayMillis(event.attempts())).update() == 1);
    }

    long retryDelayMillis(int attempts) {
        long delay = properties.retryDelay().toMillis();
        long maximum = properties.maxRetryDelay().toMillis();
        for (int n = 1; n < attempts && delay < maximum; n++) {
            delay = Math.min(maximum, delay * 2);
        }
        return delay;
    }
}
