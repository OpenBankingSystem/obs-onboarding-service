# Kafka lifecycle events

The default topic is `obs.onboarding.events.v1`. The Kafka record key is the
canonical onboarding workflow UUID. The value is UTF-8 protobuf JSON defined by
[`OnboardingEvent`](../api/src/main/proto/obs/onboarding/v1/events.proto), with
`schemaVersion: 1`. Private Kafka command/reply topics drive migration; this public topic only publishes status.

Each event is an immutable snapshot of a committed workflow transition:

| Event type suffix | Transition |
| --- | --- |
| `CREATED` | The approved input is persisted with state `PENDING`. |
| `RUNNING` | Kafka orchestration starts, or a legacy worker claims/reclaims the workflow. |
| `STEP_COMPLETED` | A non-final business step is committed. |
| `COMPLETED` | The activation receipt is persisted and the final step completes. |
| `RETRYABLE_FAILURE` | A recoverable dependency failure is committed. |
| `REJECTED` | A terminal domain rejection is committed. |

The full enum names have the prefix `ONBOARDING_EVENT_TYPE_`. A successful fresh
workflow produces seven events: creation, claim, four intermediate steps and
completion. A retry or lease takeover can add further transitions. Reads,
activation receipt audit entries and a completed idempotent replay publish no
new lifecycle events. `COMPLETED` describes preparation of bank access; the user
still activates the account separately through Auth.

Example completion record:

```json
{
  "schemaVersion": 1,
  "eventId": "01900000-0000-7000-8000-000000000101",
  "onboardingId": "01900000-0000-7000-8000-000000000102",
  "eventSequence": "7",
  "eventType": "ONBOARDING_EVENT_TYPE_COMPLETED",
  "state": "ONBOARDING_STATE_COMPLETED",
  "lastCompletedStep": "ONBOARDING_STEP_ACTIVATION_ISSUED",
  "legalEntityId": "01900000-0000-7000-8000-000000000011",
  "userId": "01900000-0000-7000-8000-000000000012",
  "profileId": "01900000-0000-7000-8000-000000000013",
  "occurredAt": "2026-10-10T09:00:00Z"
}
```

Protobuf JSON represents the 64-bit `eventSequence` as a decimal string. Default
and unavailable fields can be omitted. All identifiers are canonical UUID v7.
`profileId` is the Access membership profile, not the personal User Profile
record. `failureReason` is present only for failure events and contains a stable
uppercase diagnostic code. `occurredAt` is the committed workflow transition's
database timestamp, not its eventual publication time.

The contract contains opaque resource identifiers and status only. It excludes
personal data, login, bank source references, caller identity, roles, activation
secrets and receipt expiry. Do not add those fields to event snapshots. Events
do not grant access and are not an authority for authentication or membership.

## Delivery and recovery

Workflow mutation, audit insertion, sequence increment and outbox insertion use
one PostgreSQL transaction. If event insertion fails, the business mutation also
rolls back. The relay claims an unpublished row in a short local transaction,
publishes outside any database transaction, then marks it `PUBLISHED` only after
Kafka acknowledges and the relay still owns a live delivery lease.

Replicas coordinate using `SKIP LOCKED` and delivery leases. A workflow's earliest
unpublished sequence blocks its later events, including while it is waiting for
a retry. Other workflows can continue. Failed sends return the same event ID and
snapshot to `PENDING` with exponential retry delay; an expired delivery lease can
be recovered after a process crash. The relay never abandons a row because its
attempt count is high. It retries delivery only and never executes workflow
steps or calls `ResumeOnboarding`.

Delivery is **at least once**. A crash after Kafka accepts a record and before
PostgreSQL records its publication can produce a duplicate. Producer idempotence
reduces transport retries within a producer session but does not close this
Kafka/PostgreSQL commit gap. A delayed send from a worker whose lease expired can
also appear after a newer snapshot. Keying by workflow keeps its records in one
Kafka partition; consumers must still deduplicate by `eventId` and apply only
increasing `eventSequence` values.

The included listener commits its durable inbox (`onboarding.processed_events`)
and status projection (`onboarding.event_projection`) together before manually
acknowledging the Kafka record. Exact duplicate event IDs are acknowledged without
repeating the projection update. Older snapshots are recorded in the inbox but
cannot replace a newer projection. A reused event ID with changed content, a
reused workflow sequence with another event ID, malformed JSON, unsupported
schema versions or a mismatched Kafka key fail processing without acknowledgment.
Failures retry indefinitely; an invalid record requires operator repair and can
block consumer progress. There is no automatic dead-letter discard.

The projection is an internal status read model; `GetOnboarding` continues to read
the owning workflow store. Each external consumer should keep its own inbox and
business update in one local transaction, with a durable consumer-specific
identity namespace. Retain deduplication records for at least the full Kafka
replay horizon, including planned offset resets. Published outbox and inbox rows
are retained; there is no automatic cleanup job.

Migration V2 sets existing workflows' event sequence to zero. It does not
backfill historical events or publish existing completed workflows on reads or
replays. Their next actual transition publishes its new snapshot. Consumers must
treat events as snapshots and tolerate missing earlier transitions and sequence
gaps. A separate explicit backfill would be needed for a complete historical
projection.

## Deployment

Provision the configured topic before starting the relay and listener, with
partition count, replication and minimum in-sync replicas suited to the bank's
Kafka deployment. The service does not provision topics. Keep all events for a
workflow under the workflow key and use a stable consumer group across replicas
and restarts. Changing the topic, key strategy, partition count or consumer group
requires planning for ordering and replay.

Use deployment-managed Kafka TLS/SASL credentials and topic/group ACLs. Set
standard Spring Kafka connection properties through the deployment's protected
configuration, such as `spring.kafka.properties.security.protocol` and the
appropriate `spring.kafka.properties.ssl.*` / `spring.kafka.properties.sasl.*`
settings. The producer needs topic write access; the listener needs topic read
and consumer group access. Workload mTLS for gRPC does not configure Kafka
authentication. See [configuration](configuration.md) for the service settings.

Database readiness is independent of Kafka connectivity. Broker outages leave
events durable in the outbox while accepted Kafka workflows wait safely in the database. Legacy gRPC workflows can continue. Monitor pending
outbox age, delivery attempts, expired delivery leases and consumer lag; resolve
Kafka or consumer failures before the retained backlog grows beyond the
deployment's capacity.
