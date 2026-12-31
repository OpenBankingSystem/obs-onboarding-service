# Первинне відкриття рахунку юридичної особи

Публічний процес заявки відокремлений від довіреної міграції клієнтів зі старого
ДБО. Потенційний клієнт підтверджує телефон, вибирає рахунок, заповнює анкету,
проходить ідентифікацію, перевіряє документи, підписує їх та отримує рішення банку.
Зміни анкети перед підписанням потребують повторної ідентифікації та нового пакета
документів. Після підписання зміни дозволяються лише після запиту банку на уточнення.

React-майстер розташований у сусідньому `digital-banking-office`: кнопка
**Відкрити рахунок компанії** на екрані входу. Йому не потрібна корпоративна
Auth-сесія. Заявка, незалежна SMS-сесія та незавершені операції зберігаються у
власній схемі `onboarding`; реєстр Corporate не використовується для чернеток.

## Банківська інтеграція

`OpeningProvider` — контракт довіреного адаптера банку. `HttpOpeningProvider`
передає запити через HTTPS із mTLS; він не є реалізацією SMS-шлюзу, ЄДР, AML,
Дії або АБС. Ці системи підключає адаптер банку, який має повернути перевірені
результати. Без налаштованого адаптера процес не видає SMS-коди, підписи,
позитивні рішення або номери рахунків.

```mermaid
sequenceDiagram
    participant UI as Майстер заявки
    participant O as Onboarding
    participant DB as БД Onboarding
    participant B as Банківський адаптер
    UI->>O: команда + bearer + revision + Idempotency-Key
    O->>DB: зберегти зашифровану операцію й зарезервувати revision
    O->>B: той самий requestId + idempotencyKey + snapshotHash (mTLS)
    B-->>O: підтверджений результат + evidence
    O->>DB: перевірити прив'язку, записати результат та аудит
    O-->>UI: збережений стан заявки
```

Мережеві виклики виконуються поза транзакціями БД. Повтор невизначеного
результату використовує збережену команду та той самий ключ, тому адаптер
**зобов'язаний** дедуплікувати операції, включно з SMS, підписанням і створенням
рахунків. Інший payload під тим самим ключем має відхилятися.

Фоновий worker продовжує збережені операції й розгляд/відкриття після закриття
вкладки або завершення applicant-сесії. Він використовує ті самі збережені
requestId та ключі; кількість паралельних викликів обмежена. Налаштування:
`ONBOARDING_OPENING_RECOVERY_POLL_INTERVAL=5s`,
`ONBOARDING_OPENING_RECOVERY_INITIAL_DELAY=10s`,
`ONBOARDING_OPENING_RECOVERY_CONCURRENCY=2` (1–8).

## Увімкнення

За замовчуванням `ONBOARDING_OPENING_ENABLED=false`. Для справжньої інтеграції:

| Налаштування | Значення |
| --- | --- |
| `ONBOARDING_OPENING_ENABLED` | `true` |
| `ONBOARDING_OPENING_ENCRYPTION_KEY` | Base64 окремих випадкових 32 байтів |
| `ONBOARDING_OPENING_PROVIDER_URL` | HTTPS база контракту адаптера, наприклад `https://bank-adapter.internal/account-opening/v1/` |
| `SPRING_PROFILES_ACTIVE` | додати `opening-provider` до наявних профілів |
| `ONBOARDING_OPENING_PROVIDER_TLS_CERTIFICATE` | PEM клієнтського сертифіката Onboarding |
| `ONBOARDING_OPENING_PROVIDER_TLS_PRIVATE_KEY` | PEM приватного ключа клієнта |
| `ONBOARDING_OPENING_PROVIDER_TLS_CA` | PEM довіреного CA адаптера |
| `ONBOARDING_TRUSTED_PROXY_CIDRS` | адреса gateway; без неї увімкнений сценарій не запуститься поза `dev`/`test`/`local` |
| `GATEWAY_ONBOARDING_URI` | HTTP(S) адреса сервісу; локально `http://127.0.0.1:18087` |

Профіль `opening-provider` вмикає транспорт адаптера. Окремо можна керувати ним
через `ONBOARDING_OPENING_PROVIDER_ENABLED`; увімкнений транспорт вимагає HTTPS,
ключа й trust store. Redirect-и не виконуються, ім'я сервера перевіряється.
`ONBOARDING_OPENING_PROVIDER_TIMEOUT` типово `10s`, максимум `15s`, включає
читання тіла. Відповідь обмежено 32 MiB через
`ONBOARDING_OPENING_PROVIDER_MAX_RESPONSE_BYTES` (максимум 32 MiB).

Ліміти SMS-кодів, спільні для всіх екземплярів (лічильники в PostgreSQL):

| Хто | За годину | За добу | Код `429` |
| --- | --- | --- | --- |
| Один телефон (і не більш як 3 за хвилину) | 5 | 10 | `OTP_RATE_LIMITED` |
| Одна адреса заявника, для IPv6 — `/64` | `ONBOARDING_OPENING_SMS_ADDRESS_PER_HOUR=10` | `ONBOARDING_OPENING_SMS_ADDRESS_PER_DAY=30` | `SMS_SENDER_LIMITED` |
| Увесь банк | `ONBOARDING_OPENING_SMS_TOTAL_PER_HOUR=200` | `ONBOARDING_OPENING_SMS_TOTAL_PER_DAY=1000` | `SMS_TOTAL_LIMITED` |

Загальний ліміт обмежує витрати під час атаки з багатьох адрес, але на цей час
зупиняє й справжніх заявників. Тому він пише `ERROR` у журнал: налаштуйте за ним
сповіщення, а перед рекламною кампанією підніміть значення. Повтор запиту з тим
самим `Idempotency-Key` не рахується. Адреси зберігаються лише як HMAC. Адреса
береться з `X-Forwarded-For` тільки від `ONBOARDING_TRUSTED_PROXY_CIDRS`.

Додаткові межі: `ONBOARDING_OPENING_SESSION_LIFETIME=2h`,
`ONBOARDING_OPENING_OTP_LIFETIME=5m`,
`ONBOARDING_OPENING_OTP_MAXIMUM_ATTEMPTS=5`,
`ONBOARDING_OPENING_MAXIMUM_DOCUMENT_BYTES=5242880` (5 MiB).
Ключ шифрування має зберігатися між перезапусками; його заміна без міграції
зробить попередні зашифровані заявки й відповіді непридатними для читання.

## Контракт HTTP адаптера

Шляхи визначаються відносно `ONBOARDING_OPENING_PROVIDER_URL`:

- `GET catalog` — поточні тарифи, валюти, версія згод і перелік потрібних документів.
- `POST operations` — `OpeningProvider.OperationRequest`; відповідь — `ProviderResult`.

Обидва методи повертають `200` та `Content-Type: application/json`. Структури
зафіксовані у `OpeningModels.java` і `OpeningProvider.java`. Невідомі або повторені
JSON-поля відхиляються. У кожному POST передаються також `Idempotency-Key` та
`X-Request-Id`. Адаптер має дозволяти лише налаштований клієнтський сертифікат.

Каталог містить `tariffs: [{id,name}]`, `currencies`, `consentVersion`,
`requiredDocumentTypes` та технічні поля `integrationConfigured`,
`maximumDocumentBytes`, `otpMaximumAttempts`, `otpLifetimeSeconds`; публічна
відповідь сервісу використовує власні технічні обмеження. Сервіс не вигадує
тарифів або вартості обслуговування.

Команда містить `requestId`, `applicationId`, `revision`, `operation`,
`idempotencyKey`, `snapshotHash`, зашифрований у БД знімок `application` та
необов'язкові `reference`, `code`. Повертати потрібно точні
`requestId`, `applicationId`, `operation`, `snapshotHash`. `reference` — непрозорий
ідентифікатор зовнішньої операції; `redirectUrl` — HTTPS посилання для клієнта.
Для відкриття застосунку Дія також підтримується схема `diia:`.

| Операція | Обов'язок адаптера |
| --- | --- |
| `SEND_OTP` / `VERIFY_OTP` | Реально доставити й перевірити код для телефону заявки. Не повертати код клієнтському UI. |
| `START_IDENTITY` / `POLL_IDENTITY` | Дія.Шеринг та перевірка особи й повноважень керівника за ЄДРПОУ. Перевірити документи криптографічно та зіставити РНОКПП із директором анкети. |
| `GENERATE_DOCUMENTS` | Перевірити комплектність анкети й вкладень; сформувати актуальні заяву, анкету та договори банку. Повернути файли й SHA-256. |
| `START_SIGNING` / `POLL_SIGNING` | КЕП/Дія.Підпис у контексті майбутнього клієнта. Перевірити підписанта, підписи та точний список хешів файлів. |
| `SUBMIT_REVIEW` / `POLL_REVIEW` | Прийняти підписаний знімок, виконати KYC/AML та банківський розгляд. Повернути погодження, відхилення або запит на уточнення. |
| `OPEN_ACCOUNTS` / `POLL_ACCOUNTS` | Створити клієнта й рахунки в АБС, синхронізувати підтверджені дані з Corporate/Account та оформити доступ через погоджений процес Auth/Profile/Access. |

### Ключ активації

`POST activation-invitations` надсилає клієнту ключ активації його облікового запису:
`{onboardingId, phone, loginIdentifier, activationSecret, expiresAt}` із заголовком
`Idempotency-Key`. Відповідь — `{onboardingId, accepted: true}` лише після того, як
система повідомлень банку прийняла повідомлення саме для цього номера. Повтор із тим
самим ключем не надсилає друге повідомлення. Адаптер **не журналює ключ** і не показує
його працівникам. Без налаштованого адаптера `DeliverActivation` повертає
`ACTIVATION_DELIVERY_NOT_CONFIGURED`, і доступ не можна активувати.

`Evidence` має непрозорий `proof`, телефон, ЄДРПОУ, РНОКПП підписанта,
`documentHashes`, `expiresAt`. Для завершеного відкриття обов'язкові
`bankClientReference` та `activationReference`, внутрішній `corporateId`
і список підтверджених рахунків (`id`, `iban`, `currency`).
`activationReference` підтверджує оформлення/безпечну передачу доступу; це
**не секрет активації**, секрети не повертаються у публічному статусі заявки.
Адаптер повинен завершити реєстрацію та доступ до повернення `COMPLETED`.

`PENDING` означає, що потрібно продовжувати перевірку зовнішньої операції;
`VERIFIED` використовується для перевірок; `APPROVED`, `NEEDS_CORRECTION`,
`REJECTED` — для рішення банку; `COMPLETED` — для завершеного результату.
`reasonCode` має бути контрольованим кодом без імен, довільних повідомлень,
фінансових реквізитів або вмісту документів.

## Публічний API та захист

База: `/api/public/v1/account-opening`. Gateway публікує лише цей простір
для клієнтської аудиторії. Довірений API міграції, банківські callbacks і
адміністративні методи не стають публічними.

| Метод і шлях відносно бази | Дія |
| --- | --- |
| `GET /catalog` | Умови й доступність інтеграції |
| `POST /sessions` | `{phone, edrpou}`: кандидатська сесія та SMS |
| `POST /sessions/verify` | `{revision, code}`: підтвердити телефон; повертає новий bearer |
| `GET /application` | Читання своєї заявки після OTP |
| `PUT /application/selection` | `{revision, tariff, currencies, consents}` |
| `PUT /application/questionnaire` | `{revision, questionnaire}` |
| `POST /application/documents` | `{revision, name, contentType, contentBase64}`: PDF заявника |
| `GET /application/documents/{id}` | Власний файл через applicant bearer |
| `DELETE /application/documents/{id}` | `{revision}`: видалити PDF заявника й оновити пакет |
| `POST /application/identity[ /poll ]` | `{revision}`: почати або перевірити ідентифікацію |
| `POST /application/documents/generate` | `{revision}`: сформувати документи банку |
| `POST /application/signing[ /poll ]` | `{revision}`: почати або перевірити підписання |
| `POST /application/submit` | `{revision}`: передати підписану заявку на розгляд |
| `POST /application/status` | `{revision}`: відновити незавершену операцію або отримати рішення/відкриття |

Усі записи вимагають `Idempotency-Key` (16–128 символів `A–Z`, `a–z`, цифри,
`._:-`). Усі методи після `/sessions` вимагають власний applicant bearer;
виняток — відкритий каталог. Поточний `revision` береться з останньої відповіді.
Дія повертає оновлену заявку, а SMS-методи — `{token, expiresAt, application}`.
Неправильний OTP повертає кандидатську заявку з `failureCode=INVALID_OTP`
та `token=null`; корпоративний Auth bearer не може замінити applicant session.
Видаляти можна лише власні `APPLICANT` PDF до підписання або під час уточнення.
Документи `BANK` формуються провайдером і не редагуються заявником.

Початкова сесія може тільки завершити SMS-перевірку. Після успіху видається
новий bearer для роботи із заявкою. Bearer передається лише в `Authorization`,
зберігається в пам'яті вкладки й не потрапляє в URL або browser storage.
Сервер зберігає тільки його хеш. Повернення до збереженої заявки потребує
нового SMS-підтвердження. Втрачену відповідь із новим bearer після успішного
OTP також можна відновити через нову SMS-сесію.

Персональні дані, challenge-и, документи, provider-команди, результати й
idempotency-відповіді шифруються AES-256-GCM із прив'язкою до призначення та ID.
Пошук за телефоном/ЄДРПОУ використовує HMAC-індекс. Аудит атомарно зберігає
технічні дії й revision без анкети, файлів, OTP, IBAN або секретів.
Заявник не може передати власний позитивний результат ідентифікації,
підписання, KYC або відкриття рахунку.

JSON анкети обмежено 256 KiB, JSON завантаження документа — 8 MiB;
файл передається Base64 із власним лімітом 5 MiB. Обмеження діють також при
прямому зверненні до Onboarding і для chunked-запитів. UI не відкриває
HTML/SVG-вкладення як активний вміст. Файли завантажуються через власну
сесію заявки, а їхні хеші входять до перевіреного пакета підписання.

Зовнішні доступи й контракт адаптера треба налаштувати перед production
запуском. Тестовий провайдер існує лише в тестах; статичних SMS-кодів,
фіктивних підписів або автоматичних позитивних рішень у робочому коді немає.
