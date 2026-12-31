# obs-onboarding-service

Trusted bank migration of a company and selected employees from an approved
legacy DBO snapshot. Java 25, Spring Boot 4.0.11, PostgreSQL 18, Flyway, mTLS gRPC,
Kafka, transactional outbox and durable inbox.

Use SunJSSE with `X25519MLKEM768` (tested on Temurin 25.0.5.1). The [shared TLS 1.3 policy](../obs-tls/README.md) rejects classical key exchange. Before building with Maven directly, run `mvn -f ../obs-tls/pom.xml install`.

`BeginCompanyMigration` commits the bank snapshot, employee reservations and the
first encrypted Kafka command in one transaction. Corporate validates an existing
active company or registers and activates approved company details. Every selected
employee then follows a durable Kafka saga:

1. Rules evaluates the pinned `migration-v1` policy.
2. Corporate validates the active company before creating the identity.
3. Auth provisions a pending identity from the legacy source reference.
4. User Profile creates personal data and optional settings.
5. Corporate validates the company again.
6. Access grants exactly the policy returned by Rules.
7. Auth issues the activation grant. Onboarding stores its encrypted receipt.

| Legacy role | Initial policy |
| --- | --- |
| Owner | All 15 current business feature/action pairs |
| Regular, Reqular, Legal | Documents READ/CREATE and ACCESS_MANAGE |
| Accountant or another role | Viewer label, zero permissions |

Rules never blindly copies legacy permissions. Policies use explicit grants and
no mutable role templates. Later account permissions require an authorized Access
operation. Owner remains subject to bank account statuses, payment limits and MFA.

Each service owns its database. Commands, replies and lifecycle events use local
outboxes; receivers persist their inbox before acknowledging Kafka. Business
operations retain idempotency receipts. A retry reuses the same command ID;
completed participants replay their stored reply. Pending commands are re-driven
after 60 seconds even if Kafka lost or expired an earlier record. Invalid and
failed deliveries are retained and retried, with no automatic discard.

Accounts subscribes to public lifecycle events and keeps a durable status
projection. It does not create accounts or grant permissions from those events.
The communication service is absent from this workspace; its integration contract
is documented, but message delivery needs that service and the approved channel.

`DeliverActivation` sends the activation secret to the phone in the approved
snapshot through the bank's messaging adapter, so bank staff never see it. See
[the adapter contract](docs/account-opening.md#ключ-активації). Auth consumes the secret once during
activation; login and MFA remain separate operations. No secret or personal data
appears in the public lifecycle topic. Private command/reply payloads use AES-GCM
with a distinct key for each Onboarding/participant pair.

`BeginOnboarding` also supports one employee in Kafka mode. Existing workflows
created before this change retain their legacy gRPC execution mode for recovery.

Run `./scripts/verify.sh` with Java 25, Maven and Docker. It installs the shared
messaging library and upstream API modules, then tests with real PostgreSQL and
Kafka. `./scripts/build.sh` packages without tests. Docker context is `banking`:

```sh
docker build -f obs-onboarding-service/Dockerfile -t obs-onboarding-service .
```

See [migration API and recovery](docs/api.md), [Kafka orchestration and rollout](docs/migration-kafka.md),
[public lifecycle events](docs/events.md), [configuration](docs/configuration.md)
and the shared [messaging contract](../obs-messaging/README.md).

## Первинне відкриття рахунку

Окремий публічний процес заявки юридичної особи: SMS-сесія майбутнього клієнта,
тариф і валюти, анкета, ідентифікація через Дію, документи й підпис, рішення
банку та підтверджене відкриття рахунків. React-майстер доступний зі сторінки
входу `digital-banking-office`. Заявки зберігаються окремо від довіреної legacy
міграції, шифруються й відновлюються через нове підтвердження телефону.

Функція типово вимкнена й потребує налаштованого банківського адаптера через
HTTPS/mTLS; робочий код не містить демо-SMS або фіктивних результатів Дії,
підпису чи АБС. Контракт, межі відповідальності та налаштування:
[account-opening.md](docs/account-opening.md).

## Центральний аудит

Локальний пакет `ua.obs.onboarding.audit` формує `AuditEvent` з контракту `obs-audit-api`. Реальна зміна й запис `onboarding.audit_outbox` виконуються в одній транзакції власної БД; replay/no-op не створює нового факту. Відмови бізнес-методів після rollback та відхилені запити на явно визначені mutation endpoints записуються окремо. Звичайні reads не покриваються. Дані повідомлень, документів, секрети й токени не серіалізуються.

Вбудований Kafka relay доставляє raw protobuf JSON до `obs.audit.events.v1` з `acks=all`, idempotence, lease/fencing, повтором незмінного event ID та порядком pending rows одного ключа. Доставка at-least-once; consumer дедуплікує event ID. Спочатку розгорнути сумісний audit consumer, включно з підтримкою ANONYMOUS, і topic/producer ACL, потім цей сервіс.

- `OBS_AUDIT_RELAY_ENABLED` (типово `true`) керує relay; `false` зупиняє доставку, але outbox продовжує накопичуватися.
- `OBS_AUDIT_POLL_INTERVAL_MS` (1000), `OBS_AUDIT_BATCH_SIZE` (100), `OBS_AUDIT_PUBLISH_TIMEOUT_MS` (10000) задають межі relay.
- Kafka bootstrap: `ONBOARDING_KAFKA_BOOTSTRAP_SERVERS` (типово `kafka:9092`). TLS/SASL налаштовуються стандартними `spring.kafka` properties.
- Контролювати pending backlog/oldest row та карантин consumer; недоступність самої БД може унеможливити запис відмови й залишає bounded operational error у журналі.

Docker build context — батьківська директорія `banking`; Dockerfile збирає локальний audit API перед сервісом. `scripts/verify.sh` також встановлює API перед перевірками.
