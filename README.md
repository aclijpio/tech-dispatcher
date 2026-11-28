# tech-dispatcher — Диспетчер техники

[![CI](https://github.com/aclijpio/tech-dispatcher/actions/workflows/ci.yml/badge.svg)](https://github.com/aclijpio/tech-dispatcher/actions/workflows/ci.yml)

Платформа назначения заявок мобильным бригадам с телеметрией от машин.
Пет-проект на **Apache Kafka + микросервисы**: сага-оркестрация, транзакционный outbox,
retry/DLQ, Testcontainers, Kubernetes-манифесты.

Стек: **Java 21, Spring Boot 3.3, spring-kafka, PostgreSQL, Kafka 3.9 (KRaft, без ZooKeeper), Docker Compose, Testcontainers, Strimzi (k8s)**.

---

## Архитектура

```
                       telemetry-emulator.sh (N машин, батчи)
                                 │ POST /api/telemetry
                                 ▼
                        ┌──────────────────┐
                        │ telemetry-ingest │  ключ = device_id
                        └────────┬─────────┘
                                 ▼
                   telemetry.raw (3 партиции)
                                 │
                ┌────────────────┼──────────────────┐
                ▼                │                  │
        ┌──────────────┐         │          ┌───────────────────┐
        │ fleet-service │        │          │ notification-     │
        │ состояние в PG│        │          │ service (retry+DLQ)│
        └──────┬───────┘         │          └───────────────────┘
               │ fleet.status-changed               ▲  ▲  ▲
               │            ┌──────────────────────┘  │  │ (order.created / dispatched /
               ▼            │                         │  │  failed / fleet.status-changed)
    ┌──────────────┐  POST /api/orders                │  │
    │ dispatch-saga│◄── order.created (через outbox)──┴──┘
    │  (оркестратор)│───────── dispatch.reserved ───► fleet-service
    │   в своей PG  │◄── подтверждение (RESERVATION) ┘
    └──────┬───────┘───────── order.dispatched / order.failed ───► order-service, notification
           │ при сбое: dispatch.cancelled (компенсация) + order.failed
```

Поток happy-path: `order.created → [сага выбрала машину] → dispatch.reserved →
fleet пометил занятой → fleet.status-changed(RESERVATION) → order.dispatched → статус заявки обновлён`.

Сбой: компенсация `dispatch.cancelled` (машина возвращается в парк) + `order.failed`.
Два триггера компенсации: «хаос» в саге и таймаут подтверждения (30 с, свипер).

### Топики и события

| Топик | Ключ | Партиции | Событие |
|---|---|---|---|
| `telemetry.raw` | device_id | 3 | `TelemetryEvent` |
| `fleet.status-changed` | vehicle_id | 2 | `FleetStatusEvent` |
| `order.created` / `order.dispatched` / `order.failed` | order_id | 2 | `OrderEvent` |
| `dispatch.reserved` / `dispatch.cancelled` | vehicle_id | 2 | `ReservationEvent` / `ReservationCancelledEvent` |
| `<topic>.DLT` | как у исходного | 1 | оригинал + заголовки ошибки |

Контракты — record'ы в модуле [common](common/src/main/java/com/techdispatcher/common/events):
JSON snake_case, продюсеры отключают type-headers, консьюмеры маппят payload на свой тип.

---

## Быстрый старт (Docker Compose)

```bash
# 1) собрать jar (JDK 21)
./mvnw -DskipTests package          # Windows: mvnw.cmd или bash mvnw

# 2) поднять стек: Kafka KRaft + kafka-ui + 3×PostgreSQL + 5 сервисов
docker compose up -d --build

# 3) эмулятор парка: шлёт телеметрию каждые 2 секунды
bash scripts/telemetry-emulator.sh 10 2        # 10 машин, интервал 2с

# один батч и выход:
ONCE=1 bash scripts/telemetry-emulator.sh 10 2
```

Порты: kafka-ui **http://localhost:8080**, telemetry-ingest 8081, fleet 8082,
order 8083, saga 8084, notification 8085, Keycloak **http://localhost:8180**, Kafka EXTERNAL `localhost:29092`.

```bash
# создать заявку
curl -X POST http://localhost:8083/api/orders \
  -H "Content-Type: application/json" \
  -d '{"description":"Deliver parts to base"}'

# статус заявки
curl http://localhost:8083/api/orders

# состояние парка в fleet
docker compose exec postgres-fleet psql -U fleet -d fleet \
  -c "select vehicle_id, available, status from vehicle_state order by 1;"
```

Остановить: `docker compose down` (данные PG в named volumes; добавить `-v` чтобы стереть).

---

## Демо-сценарии

### 1. Компенсация саги («хаос»)
В compose у саги `DISPATCH_CHAOS_PROBABILITY=0.25` — ~25% заявок получат сбой
после резервирования и откатятся. Смотри логи:
```bash
docker compose logs dispatch-saga | grep -E "Сага|компенс"
docker compose logs notification-service | grep Уведомление
```
В БД fleet видно откат: машина после компенсации снова `available=true`.
Для «чистого» прогона поставь `DISPATCH_CHAOS_PROBABILITY: 0.0` в compose.

### 2. Retry + DLQ (poison-сообщение)
notification-service валится на сообщениях, у которых `vehicleId`/`orderId` начинается с `poison`.
Через kafka-ui отправь в `fleet.status-changed` (или консольным продюсером):
```json
{"vehicle_id":"poison-1","available":true,"reason":"TELEMETRY","occurred_at":1700000000000}
```
Лог покажет 3 ретрая, затем сообщение уедет в `fleet.status-changed.DLT`
с заголовками `kafka_dlt-exception-*`. Дотянуться до DLT можно в kafka-ui ( topic → Messages ).

### 3. Таймаут резервирования
Останови fleet-service во время активной саги — через 30 с свипер саги отправит
`dispatch.cancelled` + `order.failed` (компенсация «по недосмотру»).

---

## Аутентификация (Keycloak)

REST-входы защищены OAuth2/OIDC: Keycloak — identity provider, REST-сервисы — **resource-серверы**.
Механика: сервис скачивает у issuer'а публичные ключи (JWKS) и проверяет подпись каждого JWT
**локально, без похода в Keycloak на каждый запрос** — поэтому resource-серверы масштабируются свободно,
а падение Keycloak влияет только на выдачу новых токенов, не на проверку существующих.
Kafka-внутрянка аутентификации не требует (см. «Честные упрощения»).

Роли лежат в клейме JWT `realm_access.roles` и конвертируются в `ROLE_*`:

| Клиент | Флоу | Роль | Доступ |
|---|---|---|---|
| `telemetry-emulator` | client credentials (machine-to-machine) | `DEVICE` | `POST /api/telemetry` |
| `dispatcher-cli` | client credentials | `DISPATCHER` | `POST/GET /api/orders` |
| `/actuator/**` | — | — | открыт (пробы k8s/compose) |

Realm описан JSON-ом (**realm as code**): `keycloak/realm-tech-dispatcher.json` импортируется
при старте контейнера — никаких ручных кликов в админке. Админка на всякий случай:
`http://localhost:8180`, логин/пароль `admin/admin`.

```bash
# получить токен (client credentials)
TOKEN=$(curl -s -X POST http://localhost:8180/realms/tech-dispatcher/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=dispatcher-cli -d client_secret=dispatcher-secret \
  | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')

# создать заявку с токеном
curl -X POST http://localhost:8083/api/orders -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" -d '{"description":"Deliver parts"}'

# без токена → 401; токен устройства на заявках → 403
```

Эмулятор машин получает токен сам (`scripts/telemetry-emulator.sh`, client credentials,
обновление за 30 с до истечения; `SKIP_AUTH=1` — если Keycloak не поднят).

Грабли, на которые мы наступили (и вы не наступите):
- **issuer mismatch**: в dev-режиме Keycloak ставит `iss` в токене по URL запроса; с хоста это
  `localhost:8180`, а сервисы внутри сети валидируют `keycloak:8180` → все токены 401.
  Лечение: `KC_HOSTNAME=keycloak` (пининг hostname) + единый порт внутри и снаружи (`KC_HTTP_PORT: 8180`).
- **маппинг портов**: внутри compose-сети сервис ходит на родной порт контейнера, а не на
  опубликованный на хосте.
- **вложенные клеймы**: `JwtGrantedAuthoritiesConverter` читает клеймы плоско —
  `realm_access.roles` достаётся вручную (см. `SecurityConfig`).
- ленивый `SupplierJwtDecoder`: неверный issuer не валит старт приложения, а стреляет
  на первом запросе с токеном — ищите 500 в логах, а не падение контейнера.

## MCP-сервер (mcp-server)

Spring AI MCP-сервер (stdio-транспорт): AI-клиент (ZCode, Claude и т.п.) может управлять системой инструментами. Запускается как дочерний процесс; **stdout — только JSON-RPC**, логи исключительно в файл (`logback-spring.xml`, иначе протокол ломается).

| Инструмент | Что делает |
|---|---|
| `create_order` | создать заявку (сам берёт токен у Keycloak, client credentials) |
| `list_orders` | список заявок со статусами |
| `get_fleet_state` | состояние парка из БД fleet-service |
| `get_saga_states` | последние саги и их состояния |
| `list_kafka_topics` | топики с партициями/репликами |
| `read_dlq` | сообщения из `*.DLT` с заголовками ошибок |

Подключение клиента (ZCode `~/.zcode/cli/config.json` → `mcp.servers`):

```json
"tech-dispatcher": {
  "type": "stdio",
  "command": "C:\\Users\\Almaz\\.jdks\\ms-21.0.12.1\\bin\\java.exe",
  "args": ["-jar", "C:\\Users\\Almaz\\Desktop\\tech-dispatcher\\mcp-server\\target\\mcp-server.jar"]
}
```

Сервер работает на хосте, поэтому адреса — `localhost`/публикуемые порты (Kafka `:29092`, БД `:5433`/`:5435`). Все пути/секреты переопределяются env: `ORDER_API_URL`, `KEYCLOAK_*`, `FLEET_DB_*`, `DISPATCH_DB_*`, `KAFKA_BOOTSTRAP`, `MCP_LOG_FILE`.

## Наблюдаемость (Micrometer → Prometheus → Grafana)

Все 5 сервисов отдают метрики на `/actuator/prometheus` (Micrometer, registry-prometheus).
Конфигурация как код: `observability/` (scrape-config Prometheus, provisioning datasource
и дашборда Grafana).

- **Grafana**: http://localhost:3000 (admin/admin), дашборд «Tech Dispatcher — Overview»:
  up-статусы, JVM heap/threads, CPU, HTTP rate по статусам, скорость чтения консьюмеров, lag.
- **Prometheus**: http://localhost:9090 (targets: 5 сервисов).

> [!note] Латентный баг, найденный при подключении метрик
> У консьюмер-сервисов (fleet, saga, notification) не было web-стартера — actuator не слушал
> HTTP вообще, health-пробы k8s никогда бы не прошли. Фикс: `spring-boot-starter-web`
> во всех консьюмерах.

## Распределённый трейсинг (Micrometer Tracing → Zipkin) + виртуальные потоки

Каждая телеметрия/заявка получает **traceId**, который прошивается через HTTP и **заголовки
Kafka-записей** (spring-kafka observation + Brave). В Zipkin (`:9411`) виден весь путь события:

```
telemetry-ingest: http post /api/telemetry (SERVER)
  └─ telemetry-ingest: telemetry.raw send (PRODUCER)
       └─ fleet-service: telemetry.raw receive (CONSUMER)
            └─ fleet-service: fleet.status-changed send (PRODUCER)
                 ├─ dispatch-saga: receive (CONSUMER)
                 └─ notification-service: receive (CONSUMER)
```

- Зависимости: `micrometer-tracing-bridge-brave` + `zipkin-reporter-brave` (версии — из BOM Boot 3.5).
- Виртуальные потоки Java 21: `spring.threads.virtual.enabled: true` во всех сервисах.

> [!warning] Грабли трейсинга
> 1. **Кастомные фабрики листенеров** не наследуют `spring.kafka.listener.observation-enabled`
>    — включать вручную: `containerProperties.setObservationEnabled(true)`.
> 2. **Outbox рвёт трейс** по определению: событие отправляет планировщик позже HTTP-запроса.
>    Для сшивки нужно хранить traceId в outbox-строке и восстанавливать контекст при отправке.
> 3. Zipkin in-memory быстро вытесняет старые трейсы при активном скрейпе — свежий трейс
>    ищите сразу после запроса.

## Тесты

Восемь интеграционных тестов на **реальных Kafka, PostgreSQL и Keycloak** (Testcontainers,
`@ServiceConnection`). Требуется запущенный Docker.

```bash
./mvnw test
```

| Тест | Что проверяет |
|---|---|
| `FleetServiceIntegrationTest` | телеметрия → состояние в PG → `fleet.status-changed` |
| `OrderOutboxIntegrationTest` | заявка + outbox атомарно, релей публикует `order.created` |
| `SagaHappyPathTest` | заявка → резерв → подтверждение → `order.dispatched` |
| `SagaCompensationTest` | сбой подтверждения → `dispatch.cancelled` + `order.failed` |
| `NotificationDlqIntegrationTest` | poison → ретраи → сообщение в `.DLT` |
| `OrderAuthIntegrationTest` | Keycloak: 401 без токена / 201 с ролью DISPATCHER / 403 с ролью DEVICE |

### Троблшутинг окружения (Windows)
- Testcontainers не видит Docker: в `~/.testcontainers.properties` укажи
  `docker.host=npipe:////./pipe/dockerDesktopLinuxEngine` (или `docker_cli` для свежих Docker Desktop).
- Ошибка `client version 1.32 is too old`: parent pom форсит docker-java 3.7.1
  (dependencyManagement) — уже настроено, не удаляй.

---

## Kubernetes

Манифесты в [k8s/](k8s): Strimzi Kafka (KRaft, ephemeral), KafkaTopic-контракты,
PostgreSQL (Deployment+PVC+Service), деплойменты сервисов с actuator-пробами.

```bash
# 1) Strimzi (0.45+)
kubectl create namespace kafka
kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka

# 2) собрать и запушить образы (подставь свой registry вместо registry.example.com)
docker build -f telemetry-ingest/Dockerfile -t registry.example.com/tech-dispatcher/telemetry-ingest:0.1.0 .
# ... аналогично для остальных 4 сервисов
docker push ...

# 3) применить манифесты
kubectl apply -f k8s/
```

Замечания к k8s-варианту: у fleet-service `replicas: 2` (потолок — 3 партиции),
у order-service `replicas: 1` (outbox-релей без `SKIP LOCKED` не масштабируется — см. ниже).

---

## Структура репозитория

```
common-events/            контракты событий + имена топиков (модуль-библиотека)
telemetry-ingest/         REST приёма телеметрии → telemetry.raw
fleet-service/            консьюмер телеметрии: состояние машин в PG, команды резервирования
order-service/            CRUD заявок + транзакционный outbox
dispatch-saga/            оркестратор: выбор машины, резерв, компенсации, таймауты
notification-service/     консьюмер 4 топиков: retry, DLT
mcp-server/               Spring AI MCP-сервер: инструменты управления системой для AI-клиентов
scripts/                  эмулятор парка машин
k8s/                      манифесты Kubernetes (Strimzi + сервисы)
docker-compose.yml        локальный стек
```

---

## Карта тем собеседования → код

| Тема | Где смотреть |
|---|---|
| Топик/партиция/ключ/порядок | `common-events/Topics.java`, `TelemetryController` (ключ=device_id), `KafkaTopicConfig` (3 партиции) |
| Consumer group, at-least-once, manual commit | `fleet-service/TelemetryConsumer` (Acknowledgment), `KafkaConsumerConfig` (AckMode.MANUAL) |
| Продюсер: acks, идемпотентность | `application.yml` сервисов (`acks: all`, `enable.idempotence`) |
| Outbox-паттерн | `order-service/OrderService` (одна транзакция), `OutboxPublisher` (релей), тест `OrderOutboxIntegrationTest` |
| Сага-оркестрация, компенсации | `dispatch-saga/SagaOrchestrator`, `ReservationTimeoutSweeper`, тесты саги |
| Идемпотентный консьюмер | `SagaOrchestrator.onOrderCreated` (dedupe по orderId), `FleetStateService` (перезапись состояния) |
| Retry + DLQ | `notification-service/KafkaErrorConfig`, `NotificationDlqIntegrationTest` |
| Local view вместо HTTP-запросов | `dispatch-saga/VehicleView` (материализованный взгляд на парк) |
| Атомарный захват ресурса | `VehicleViewRepository.reserveIfAvailable` (conditional UPDATE) |

## Честные упрощения (и что делать «по-продакшн»

- RF=1 и один брокер — для пет-проекта; в проде replicas ≥ 3, RF=3, `min.insync.replicas=2`.
- Outbox-релей масштабируется только с блокировками (`FOR UPDATE SKIP LOCKED`) или шардированием по ключу.
- События без версионирования схемы; для эволюции — Schema Registry + Avro/Protobuf.
- Компенсация в fleet-service возвращает машину без проверки на поломку (упрощение, см. комментарий в коде).
- Пароли БД и секреты Keycloak в env без Secret'ов; в k8s — Secret/vault.
- Внутренний трафик Kafka не аутентифицируется (PLAINTEXT): в проде SASL/SSL на брокере
  и, при необходимости, OAUTHBEARER-токены для консьюмеров.
- Keycloak в dev-режиме (`start-dev`) без TLS; UI-флоу (authorization code) для людей не заведён —
  пока только machine-to-machine.
- Наблюдаемость: actuator+logs; дальше — Micrometer + Prometheus/Grafana, трейсинг с корреляцией по orderId.
