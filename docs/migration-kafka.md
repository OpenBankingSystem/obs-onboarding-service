# Kafka orchestration and rollout

Onboarding is the durable coordinator. Participants consume commands through the
shared `ua.obs:obs-messaging:0.1.0-SNAPSHOT` library, execute existing idempotent
domain operations, and enqueue an encrypted reply. Participant-owned checks may
still use their existing directory RPCs (Profile validates Auth; Access validates
Auth/Corporate). Onboarding executes its new migration steps through Kafka.

```mermaid
sequenceDiagram
    participant Bank
    participant Onboarding
    participant Corporate
    participant Rules
    participant Auth
    participant Profile
    participant Access
    Bank->>Onboarding: Approved company + selected employees snapshot
    Note over Onboarding: Commit snapshot + reservations + outbox
    Onboarding->>Corporate: Validate or register and activate company
    Corporate-->>Onboarding: Durable company receipt
    loop Each selected employee
        Onboarding->>Rules: Evaluate pinned migration-v1
        Rules-->>Onboarding: Classification + exact policy
        Onboarding->>Corporate: Validate ACTIVE company
        Corporate-->>Onboarding: ACTIVE company
        Onboarding->>Auth: Provision pending identity
        Auth-->>Onboarding: User ID
        Onboarding->>Profile: Create profile
        Profile-->>Onboarding: Profile receipt
        Onboarding->>Corporate: Validate ACTIVE company again
        Corporate-->>Onboarding: ACTIVE company
        Onboarding->>Access: Grant Rules policy
        Access-->>Onboarding: Membership ID + policy receipt
        Onboarding->>Auth: Issue activation grant
        Auth-->>Onboarding: Encrypted secret + expiry
    end
    Bank->>Onboarding: Read migration progress/results
    Onboarding-->>Bank: State + correlated employee receipts
```

| Topic | Participant / operation |
| --- | --- |
| `obs.onboarding.commands.rules.v1` | Rules: RULES_EVALUATE |
| `obs.onboarding.commands.corporate.v1` | Corporate: CORPORATE_VALIDATE, CORPORATE_REGISTER_ACTIVE |
| `obs.onboarding.commands.auth.v1` | Auth: AUTH_PROVISION, AUTH_ACTIVATION |
| `obs.onboarding.commands.profile.v1` | User Profile: PROFILE_CREATE |
| `obs.onboarding.commands.access.v1` | Access: ACCESS_GRANT |
| `obs.onboarding.replies.v1` | Onboarding receives authenticated participant results |
| `obs.onboarding.events.v1` | Public status snapshots; Accounts and Onboarding projections |

The record key is workflow UUID. Command ID is also the business operation's
idempotency key. Reply envelopes bind the original workflow/command, source,
target, operation and outcome as AES-GCM authenticated data. Each participant has
its own 32-byte key shared only with Onboarding. Other participants cannot decrypt
its commands or activation replies. Reply IDs are persisted before handling and
remain stable across crash recovery. Unsupported operations produce safe,
durable rejection codes; transient failures retain the inbox for retry.

Delivery is at least once. This closes the accepted-request loss windows:

- Snapshot/state and next command share one PostgreSQL commit.
- Receivers commit encrypted inbox before Kafka ACK; automatic offset commits are disabled.
- A domain commit preceding reply creation is replayed through its stored business receipt.
- Inbox completion and reply outbox insertion share one transaction.
- Publishers mark PUBLISHED only after `acks=all` and a live fenced lease.
- Every 60 seconds, Onboarding requeues outstanding published commands with their original IDs/envelopes. A completed participant requeues its stored reply when receiving that same command. This recovers replies/commands even after broker record expiry.

No delivery is discarded after a retry limit. A permanently rejected business
operation is retained for bank remediation. State cannot undo an already committed
identity/company/membership; partial durable IDs and receipts support that process.

## Deployment

1. Build/install `obs-messaging` and the Auth/Profile/Access/Rules API modules.
2. Apply each service's Flyway migrations through normal startup. Each database
   has its own messaging inbox/outbox; there is no cross-database transaction.
3. Provision and validate all seven topics with
   `./scripts/create-kafka-topics.sh`. Defaults are 6 partitions, replication 3,
   minimum ISR 2, no unclean leader election and unlimited time/size retention.
   For a local single broker, explicitly set `KAFKA_REPLICATION_FACTOR=1` and
   `KAFKA_MIN_INSYNC_REPLICAS=1`. Configure persistent broker volumes and backups.
4. Generate independent keys (`openssl rand -base64 32`) for Rules, Corporate,
   Auth, Profile and Access. Set the corresponding `*_ONBOARDING_KEY` in Onboarding
   and that participant. Retain/back up keys together with retained envelopes.
5. Configure Kafka TLS/SASL and least-privilege topic/group ACLs through each
   service's protected Spring Kafka configuration. A participant can read its
   command topic and write replies; Onboarding writes commands and reads replies.
   Status subscribers need events read and their own consumer group only.
6. Enable participants, then Onboarding. Match each configured technical caller
   to its service's existing allowlists. Bank callers authenticate to Onboarding
   separately; a Kafka participant never trusts a caller URI from message payload.

| Service | Enable flag | Kafka broker variable | Key / caller |
| --- | --- | --- | --- |
| Onboarding | ONBOARDING_KAFKA_WORKFLOW_ENABLED=true (default) | ONBOARDING_KAFKA_BOOTSTRAP_SERVERS | All five peer keys; ONBOARDING_ADMINISTRATORS for bank callers |
| Rules | RULE_KAFKA_ENABLED=true (default) | RULE_KAFKA_BOOTSTRAP_SERVERS | RULE_ONBOARDING_KEY |
| Corporate | CORPORATE_ONBOARDING_KAFKA_ENABLED=true | CORPORATE_KAFKA_BOOTSTRAP_SERVERS | CORPORATE_ONBOARDING_KEY / CORPORATE_ONBOARDING_CALLER |
| Auth | AUTH_ONBOARDING_KAFKA_ENABLED=true | AUTH_KAFKA_BOOTSTRAP_SERVERS | AUTH_ONBOARDING_KEY / AUTH_ONBOARDING_CALLER |
| User Profile | PROFILE_ONBOARDING_KAFKA_ENABLED=true | PROFILE_KAFKA_BOOTSTRAP_SERVERS | PROFILE_ONBOARDING_KEY / PROFILE_ONBOARDING_CALLER |
| Access | ACCESS_KAFKA_ENABLED=true | ACCESS_KAFKA_BOOTSTRAP_SERVERS | ACCESS_ONBOARDING_KEY / ACCESS_KAFKA_CALLER |
| Accounts | ACCOUNT_ONBOARDING_KAFKA_ENABLED=true | ACCOUNT_KAFKA_BOOTSTRAP_SERVERS | No private command key; public status subscriber only |

Configure the Auth/Profile/Corporate caller variables explicitly, for example
`spiffe://obs.internal/onboarding` (also the Access default). Add that identity to Auth's
provisioning and activation allowlists, Profile creators, Corporate readers and
writers, and Access administrators. Configure a different trusted identity where
required by the bank. Existing participant Kafka adapters default disabled until
keys and broker access are configured; Rules/Onboarding require valid keys at
startup when enabled.

Retained DB inbox/outbox/snapshot data and broker replicas are the recovery
sources. Protect PostgreSQL and Kafka volumes, take consistent backups, retain
keys, monitor disk space and exercise restore procedures. `acks=all` requires
replication/minimum ISR configuration; a single broker does not provide quorum
protection. The implementation cannot survive loss of every database/broker copy.
No cleanup job currently deletes snapshots, messages or deduplication receipts.
Plan retention only after an explicit reconciliation/archive procedure.

Monitor oldest pending inbox/outbox/current command, retries, expired leases,
consumer lag, rejected migrations and disk usage. Private payloads and receipt
secrets must never appear in logs. Fix invalid routing, credentials, invalid
records or domain restrictions; restarting workers automatically resumes retained
work. Public events replay requires the original topic data or explicit
republication from the retained event outbox. For an individual workflow, run
`scripts/replay-lifecycle-events.sql` with psql `ON_ERROR_STOP=1` and
`workflow_id=<UUID>` against the restored Onboarding database. It requeues
published snapshots with their original IDs, so durable subscribers deduplicate
them and projections never regress. It executes no business operation. The relay
does not auto-republish already acknowledged historical snapshots.

## Additional subscribers

Accounts has a durable event inbox and monotonic status projection. Lifecycle
messages authorize no account grants, account creation, payment limit updates or
balance migration. Those operations need separate bank-approved contracts.

There is no `obs-communication-service` directory in this workspace. Integrate its
status notifications through a separate consumer group and transactional inbox;
use a private encrypted command/reply topic if it needs approved contact/secret
material. The shared library is available for that future participant, but no
email/SMS or activation-secret delivery channel is invented here.
