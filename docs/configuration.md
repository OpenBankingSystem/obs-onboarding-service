# Configuration

gRPC listens on 9097 and HTTP health on 8087. All onboarding operations require a
client certificate from the configured CA with exactly one allowlisted SPIFFE URI.
HTTP exposes health endpoints only; all other HTTP routes are denied.

| Environment variable | Purpose |
| --- | --- |
| `ONBOARDING_DB_URL` | Own PostgreSQL JDBC URL |
| `ONBOARDING_DB_USERNAME` / `ONBOARDING_DB_PASSWORD` | Own database credentials |
| `ONBOARDING_TLS_CERTIFICATE` / `ONBOARDING_TLS_PRIVATE_KEY` / `ONBOARDING_TLS_CA` | PEM workload certificate, key and trust CA |
| `ONBOARDING_ADMINISTRATORS` | Comma-separated exact bank workflow SPIFFE identities; empty denies all calls |
| `ONBOARDING_RECEIPT_KEY` | Required Base64 encoded 32-byte AES key for activation receipts |
| `ONBOARDING_KAFKA_WORKFLOW_ENABLED` | Enable Kafka migration coordinator; default `true`. False retains controlled legacy mode. |
| `RULE_ONBOARDING_KEY` / `CORPORATE_ONBOARDING_KEY` / `AUTH_ONBOARDING_KEY` / `PROFILE_ONBOARDING_KEY` / `ACCESS_ONBOARDING_KEY` | Required independent Base64 AES-256 peer keys in Kafka mode; also set in matching participant. |
| `ONBOARDING_AUTH_ADDRESS` | Defaults to `obs-auth-service:9090` |
| `ONBOARDING_PROFILE_ADDRESS` | Defaults to `obs-user-profile-service:9093` |
| `ONBOARDING_CORPORATE_ADDRESS` | Defaults to `obs-corporate-service:9090` |
| `ONBOARDING_ACCESS_ADDRESS` | Defaults to `obs-corporate-access-service:9094` |
| `ONBOARDING_GRPC_PORT` / `ONBOARDING_HTTP_PORT` | Default 9097 / 8087 |
| `ONBOARDING_KAFKA_BOOTSTRAP_SERVERS` | Kafka broker addresses; default `kafka:9092` |
| `ONBOARDING_OUTBOX_ENABLED` | Run the scheduled Kafka relay; default `true`. Events are still persisted when disabled. |
| `ONBOARDING_OUTBOX_TOPIC` | Lifecycle event topic; default `obs.onboarding.events.v1` |
| `ONBOARDING_OUTBOX_POLL_INTERVAL` | Delay between relay batches; default `1s` |
| `ONBOARDING_OUTBOX_BATCH_SIZE` | Maximum events published per batch; default `50` |
| `ONBOARDING_OUTBOX_LEASE_DURATION` | Recoverable delivery lease; default `40s` |
| `ONBOARDING_OUTBOX_PUBLISH_TIMEOUT` | Bound on waiting for a send result; default `10s` |
| `ONBOARDING_OUTBOX_RETRY_DELAY` / `ONBOARDING_OUTBOX_MAX_RETRY_DELAY` | Initial and capped exponential delay; defaults `1s` / `1m` |
| `ONBOARDING_EVENTS_CONSUMER_ENABLED` | Run the included durable status projection listener; default `true` |
| `ONBOARDING_EVENTS_CONSUMER_GROUP` | Stable Kafka group and durable inbox namespace; default `obs-onboarding-projection-v1` |

Issue this workload its own certificate. The same onboarding workload SPIFFE ID
must be present in Auth's provisioning and activation caller allowlists,
Profile's creators, Corporate's readers/writers and Access's administrators. Bank callers
authenticate separately to this service; their identity is stored in its audit
history and owns the workflow. They must authorize the human bank operation.

Retain the receipt key across replicas and restarts. Protect the key in secret
management and back up it with the database according to the deployment's secret
retention policy. Changing the key prevents decryption of existing receipts.
Use database/storage encryption for retained personal input and restrict database
access; activation secrets are additionally encrypted with authenticated AES-GCM
bound to the workflow ID and original caller. Payloads and secrets are never
logged by this service.

Readiness includes the own database. Kafka migration returns RUNNING immediately
and workers resume pending work automatically. Broker/dependency outages retain
the current inbox/outbox command. Commands are re-driven every 60 seconds with
the same ID. Legacy workflows still use the original 1.5-second gRPC deadlines
and 40-second leases. See [rollout and participant flags](migration-kafka.md).

Kafka uses string serializers, `acks=all` and producer idempotence. Default
producer `max.block.ms` is 5000, `delivery.timeout.ms` is 10000,
`request.timeout.ms` is 5000 and `linger.ms` is zero. Consumers disable automatic
offset commits and acknowledge only after the inbox/projection transaction has
committed. Configure Kafka security through standard Spring Kafka TLS/SASL
properties in protected deployment configuration. The gRPC PEM bundles do not
supply Kafka credentials.

Relay settings are validated at startup: poll interval 100 ms–1 minute, batch
size 1–1000, lease duration 30 seconds–5 minutes, publish timeout 1 second–1 minute,
initial retry 100 ms–1 minute and maximum retry up to 1 hour. The lease must cover
at least twice the publish timeout plus 5 seconds. The actual producer's
`delivery.timeout.ms` must not exceed the publish timeout, and `max.block.ms` plus
the publish timeout plus 5 seconds must fit inside the lease. If changing these
settings, update the standard `spring.kafka.producer.properties.*` timeout
settings together. Invalid combinations stop startup.

Pre-provision all private command/reply topics and the public lifecycle topic, plus Kafka topic/group ACLs. See [Kafka lifecycle events](events.md)
for snapshots, duplicates, migration, replay retention and operational recovery.
