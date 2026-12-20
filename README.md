# Trending TopK

[![CI](https://github.com/GuruProger/trending-topk/actions/workflows/ci.yml/badge.svg)](https://github.com/GuruProger/trending-topk/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)

**In-memory сервис топ-N поисковых запросов за последние 5 минут.** Читает поток из Kafka, агрегирует его в 300
односекундных бакетах, отдаёт топ из кэша за ~100 нс и защищается от накруток. Go 1.26, Kafka, Prometheus, Grafana —
весь стек поднимается одной командой `docker compose up -d --build`. Поддерживает горизонтальное масштабирование:
партиционирование Kafka по `hash(query)`, несколько реплик в одной consumer group и сетевой merge top-K через
отдельный internal-listener (`INTERNAL_PORT`, по умолчанию `8081`; TLS/mTLS опционально). Дополнительно: прогрев
окна из per-replica снапшотов в Redis, readiness `/ready`, token-bucket rate limiting публичного API, версионируемый
schema registry события, Helm-чарт и Alertmanager.

[![Grafana dashboard](docs/screenshots/grafana-dashboard.png)](docs/screenshots/grafana-dashboard.png)

<sub>Grafana после демо-прогона: rate событий по статусам, p95/p99 API, storage, anti-bot, Kafka lag и cache rebuild.</sub>

## ⚡ TL;DR

**Что это.** In-memory сервис топ-N поисковых запросов за скользящее 5-минутное окно: Kafka → consumer с
commit-safe дедупликацией и DLQ → шардированное по `hash(query)` окно → HTTP API с локальным TTL-кэшем.
Несколько реплик делят партиции Kafka и собирают глобальный top-K через internal-listener; Redis хранит общее
состояние и per-replica снапшоты окна, Prometheus/Grafana/Alertmanager — наблюдаемость.

**Ключевые цифры (замеры на 8 CPU/16 ГБ в Docker, не SLA):**
- 1 реплика: ~20.8k req/s, p99 ~16.6 ms; 2/4 реплики: суммарно ~18.5k/~19.2k req/s (fan-out на каждый запрос).
- 42 метрики Prometheus, 15 алертов; 256 unit-тестов, 3 fuzz-цели, 15 бенчмарков, 4 интеграционных E2E-теста.
- CI из трёх jobs: `test` (fmt/build/vet/lint/race/fuzz smoke), `integration` (pipeline + smoke + snapshot
  warmup), `cluster` (multi-replica merge + chaos остановки реплики).

**Быстрый запуск:**
```bash
docker compose up -d --build
docker compose --profile demo run --rm producer
curl "http://localhost:8080/api/v1/trending?limit=10"
```

**Честные ограничения.** Это не production-ready HA: доставка at-least-once, ownership окна не мигрирует при
ребалансе, снапшоты best-effort и не привязаны к committed offset, rate limit локальный на процесс, Alertmanager
в compose без реальных уведомлений, Helm-чарт без PDB/NetworkPolicy/Ingress. Полный список —
[«Ограничения и развитие»](#-ограничения-и-развитие), архитектурные решения — в [ADR](docs/adr/).

## 📋 Содержание

- [⚡ TL;DR](#-tldr)
- [🎯 Задача](#-задача)
- [🚀 Быстрый старт](#-быстрый-старт)
- [📁 Структура проекта](#-структура-проекта)
- [🏗 Архитектура](#-архитектура)
- [📦 Контракт данных (payload)](#-контракт-данных-payload)
- [🔌 API](#-api)
- [🎭 Бизнес-логика](#-бизнес-логика)
- [⚖️ Trade-offs и обоснование решений](#-trade-offs-и-обоснование-решений)
- [⚡ Производительность](#-производительность)
- [📊 Мониторинг](#-мониторинг)
- [📈 Масштабирование](#-масштабирование)
- [🧪 Тестирование](#-тестирование)
- [🧭 Ограничения и развитие](#-ограничения-и-развитие)

---

## 🎯 Задача

Спроектировать и реализовать in-memory сервис, который:

- Читает поток поисковых запросов из брокера сообщений (Kafka)
- Хранит скользящее окно событий за последние **5 минут**
- Отдаёт топ-N запросов с минимальной задержкой (p99 < 5ms)
- Выдерживает нагрузку, где **чтений в 10–50 раз больше, чем записей**
- Фильтрует накрутки от конкурентов/парсеров
- Позволяет маркетологам управлять стоп-листом «на лету»

**Ключевой вызов:** горячий путь должен работать исключительно в оперативной памяти без обращения к внешним БД, иначе
виджет на главной странице не справится с нагрузкой.

---

## 🚀 Быстрый старт

### Требования

- **Docker Engine 24+ и Docker Compose v2** — для запуска всего стека (рекомендуемый путь)
- **Go 1.26** — только для локальной разработки без контейнеров

### Запуск в Docker

```bash
# 1. Собираем образ и поднимаем весь стек (Kafka, Redis, сервис, Prometheus, Grafana)
docker compose up -d --build

# 2. Отправляем демо-события (одноразовый producer)
docker compose --profile demo run --rm producer

# 3. Проверяем результат
curl "http://localhost:8080/api/v1/trending?limit=10"

# 4. Smoke-проверка: демо-продюсер + ожидаемые метрики + API (быстро, ~3с)
make smoke
```

Демо-продюсер отправляет 15 событий двумя батчами и детерминированно демонстрирует работу анти-бота:
**9 `accepted` + 6 `blocked_antibot`** (5 событий бота → 3/2, 4 разных запроса → 4/0, ещё 3 спама → 0/3,
пауза чуть больше `ANTIBOT_REFILL_INTERVAL`, затем 2 спама → 1/1 и 1 событие второго бота → 1/0).
`scripts/smoke.sh` проверяет прирост этих счётчиков и ответ `/api/v1/trending`.

В Docker Compose сервис по умолчанию запускается с `STORAGE_SHARDS=4` и общим Redis
(`REDIS_URL=redis://redis:6379/0`): окно top-K шардируется по `hash(query)` внутри процесса, а стоп-лист и анти-бот
разделяются между репликами через Redis. Без `REDIS_URL` сервис работает полностью локально (in-process шардирование,
стоп-лист в файле/памяти, локальный анти-бот).

> `kafka-init` — одноразовый контейнер: создаёт `KAFKA_TOPIC` (по умолчанию `search_events`) и `KAFKA_DLQ_TOPIC`
> (по умолчанию `search_events_dlq`) с `KAFKA_PARTITIONS` партициями (по умолчанию `4`) до старта consumer'а и
> завершается с кодом `0`. Это исключает ситуацию, когда consumer вступает в группу раньше, чем появился топик, и
> навсегда остаётся с нулём партиций. Исходный топик ограничен `max.message.bytes=1MB`, DLQ — `4MB` (payload в DLQ
> хранится в base64 и занимает примерно на 33% больше).

#### Кластер из двух реплик (горизонтальное масштабирование)

```bash
# app-a: public :18080, internal :18082; app-b: public :18081, internal :18083.
# Kafka с 4 партициями, общие Redis и consumer group; PEER_URLS указывают на :8081 внутри сети.
INTERNAL_TOKEN=dev-secret make cluster-up

# Любая реплика отдаёт глобальный top-K, опрашивая пиров через internal-listener (в compose это :8081)
curl "http://localhost:18080/api/v1/trending?limit=10"
curl "http://localhost:18081/api/v1/trending?limit=10"

# Публичный порт не обслуживает /internal/top (404), internal доступен на :18082/:18083
curl -i "http://localhost:18080/internal/top"
curl -H "Authorization: Bearer dev-secret" "http://localhost:18082/internal/top?limit=5"

# Остановить и удалить volume'ы кластерного стека
make cluster-down
```

Реплики входят в один `KAFKA_GROUP_ID`: партиции делятся между ними, сообщения продюсеров/loadgen ключуются `query`
(`kafka.Hash`), поэтому все события одного запроса попадают в одну партицию и на одну реплику. `/api/v1/trending`
суммирует локальный top и ответы пиров (`PEER_URLS`); при недоступном пире возвращается `partial: true`.
`/internal/top` вынесен на отдельный internal-listener (`INTERNAL_PORT=8081`), защищён `INTERNAL_TOKEN`, если он
задан, и поддерживает TLS/mTLS (`INTERNAL_TLS_*`). Подробности и ограничения — в разделе
[«Масштабирование»](#-масштабирование), [ADR-0003](docs/adr/0003-horizontal-scaling.md) и
[ADR-0005](docs/adr/0005-operational-readiness.md).

### Остановка

```bash
docker compose down       # остановить стек, данные Prometheus/Grafana сохранить
docker compose down -v    # остановить и удалить volume'ы
```

### Доступные сервисы

| Сервис        | URL                                                        | Логин/Пароль      |
|---------------|------------------------------------------------------------|-------------------|
| API           | http://localhost:8080                                      | —                 |
| Health        | http://localhost:8080/health                               | —                 |
| Readiness     | http://localhost:8080/ready                                | —                 |
| Internal API  | http://localhost:8081/internal/top (порт `INTERNAL_PORT`)  | `INTERNAL_TOKEN` (если задан) |
| Internal Health | http://localhost:8081/health                             | —                 |
| OpenAPI       | http://localhost:8080/openapi.yaml                         | —                 |
| Metrics       | http://localhost:8080/metrics                              | —                 |
| Redis         | `redis:6379` (внутри compose-сети)                         | —                 |
| Prometheus    | http://localhost:9090                                      | —                 |
| Alertmanager  | http://localhost:9093                                      | —                 |
| Алерты        | http://localhost:9090/alerts                               | —                 |
| Grafana       | http://localhost:3000                                      | `admin` / `admin` |

Публичный порт `8080` не обслуживает `/internal/top` и возвращает на него `404`. В кластерном override
(`docker-compose.cluster.yml`) поднимаются `app-a` (public `:18080`, internal `:18082`) и `app-b` (public `:18081`,
internal `:18083`).

Стоп-лист и анти-бот в Docker по умолчанию хранятся в Redis (volume `redis_data`, включён AOF). Локальный JSON-файл
стоп-листа (volume `stoplist_data`, `/data/stoplist.json`) используется только в локальном режиме без `REDIS_URL`.
Запись в стоп-лист (`POST`/`DELETE`) защищается Bearer-токеном `API_TOKEN`, чтение можно закрыть отдельным
read-only токеном `API_READ_TOKEN`. Токены поддерживают ротацию через `*_PREVIOUS`-переменные.

### Конфигурация (env)

| Переменная | По умолчанию | Назначение |
|------------|--------------|------------|
| `SERVER_PORT` | `8080` | Порт публичного HTTP API (1..65535) |
| `INTERNAL_PORT` | `8081` | Отдельный internal-listener для `GET /internal/top` и `GET /health` (1..65535, не равен `SERVER_PORT`); пусто — internal-listener выключен вместе с `/internal/top` |
| `INTERNAL_TLS_CERT_FILE` | пусто | Путь к PEM-сертификату internal-listener; задаётся только парой с `INTERNAL_TLS_KEY_FILE` (TLS 1.2+) |
| `INTERNAL_TLS_KEY_FILE` | пусто | Путь к PEM-ключу internal-listener; без сертификата или при некорректном файле сервис не стартует |
| `INTERNAL_TLS_CA_FILE` | пусто | CA для mTLS: internal-listener требует клиентский сертификат (`RequireAndVerifyClientCert`), а HTTP-клиент Merger проверяет по этому CA сертификат пира (требует cert/key) |
| `API_TOKEN` | пусто | Bearer-токен для `POST`/`DELETE` стоп-листа (и pprof); пусто — запись без авторизации |
| `API_TOKEN_PREVIOUS` | пусто | Предыдущий write-токен на время ротации; принимается наравне с `API_TOKEN` |
| `API_READ_TOKEN` | пусто | Bearer-токен только для `GET` стоп-листа; пусто — чтение публичное (если не задан только `API_READ_TOKEN_PREVIOUS`) |
| `API_READ_TOKEN_PREVIOUS` | пусто | Предыдущий read-токен на время ротации |
| `CORS_ALLOWED_ORIGIN` | `*` | `*`, origin или список origin через запятую; пусто — CORS выключен |
| `LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error`; JSON-логи в stdout |
| `ENABLE_PPROF` | `false` | Включает `/debug/pprof/*` (если задан `API_TOKEN` — требует write-токен) |
| `PEER_URLS` | пусто | CSV базовых URL остальных реплик (`http(s)://host[:port]`) для сетевого merge top-K; пусто — single-node режим без fan-out |
| `INTERNAL_TOKEN` | пусто | Bearer-токен для `GET /internal/top` и запросов Merger к пирам; пусто — внутренний endpoint без авторизации |
| `MERGE_TIMEOUT` | `2s` | Таймаут одного сетевого merge top-K (должен быть > 0) |
| `API_RATE_LIMIT_RPS` | `0` | Лимит запросов/с на клиента (Bearer-токен или IP) для путей с префиксом `/api/v1/`; `0` — rate limiting выключен |
| `API_RATE_LIMIT_BURST` | `200` | Размер burst token bucket (> 0) |
| `API_RATE_LIMIT_MAX_CLIENTS` | `10000` | Максимум ключей клиентов в памяти (> 0); при переполнении вытесняются неактивные > 10 минут |
| `KAFKA_BROKERS` | `localhost:9092` | Адреса брокеров Kafka через запятую; каждый в формате `host:port` |
| `KAFKA_TOPIC` | `search_events` | Топик с событиями (непустой, без пробелов по краям) |
| `KAFKA_GROUP_ID` | `trending_service` | Consumer group (непустой; одинаковый у всех реплик кластера) |
| `KAFKA_PARTITIONS` | `4` (compose) | Число партиций `KAFKA_TOPIC` и `KAFKA_DLQ_TOPIC`, создаваемых `kafka-init` в Docker Compose (`>= числа реплик`) |
| `CONSUMER_DEDUP_CACHE_SIZE` | `100000` | Размер локального LRU-кэша дедупликации по `event_id` (если `REDIS_URL` не задан) |
| `CONSUMER_DEDUP_TTL` | `1h` | TTL ключа `event_id` в Redis-дедупликации (при `REDIS_URL`) |
| `KAFKA_DLQ_TOPIC` | `search_events_dlq` | Dead-letter topic для poison-сообщений (`invalid_json`/`invalid_query`); пусто — DLQ выключен |
| `STORAGE_WINDOW_SIZE` | `5m` | Размер скользящего окна |
| `STORAGE_BUCKET_SIZE` | `1s` | Бакет окна; кратен секунде и делит окно нацело |
| `STORAGE_CACHE_TTL` | `500ms` | TTL кэша топа |
| `STORAGE_STOPLIST_FILE` | пусто | JSON-файл стоп-листа; пусто — только память (в Docker `/data/stoplist.json`) |
| `STORAGE_MAX_QUERY_LENGTH` | `256` | Максимальная длина `query` в байтах; длиннее — `query_too_long` до анти-бота/хранения |
| `STORAGE_MAX_UNIQUE_QUERIES` | `100000` | Максимум уникальных query в окне; новые сверх лимита — `cardinality_exceeded` |
| `STORAGE_SNAPSHOT_INTERVAL` | `10s` | Период сохранения снапшота окна в Redis (`0` — выключено; иначе `>= 1s`; без `REDIS_URL` выключено) |
| `STORAGE_SNAPSHOT_TTL` | `15m` | TTL ключа снапшота окна в Redis; при включённых снапшотах должен быть строго больше интервала |
| `REPLICA_ID` | hostname | Идентификатор реплики для ключа снапшота `<prefix>:window:<replica_id>` (непустой; в compose/Helm — стабильное имя реплики/пода) |
| `STORAGE_SHARDS` | `1` (`4` в compose) | Число in-process шардов по `hash(query)` (1..64); 1 — один RingBuffer |
| `REDIS_URL` | пусто (`redis://redis:6379/0` в compose) | URL Redis для разделяемых стоп-листа и анти-бота (`redis://`/`rediss://`); пусто — локальный режим |
| `REDIS_KEY_PREFIX` | `trending-topk` | Префикс ключей Redis (`<prefix>:stoplist:words`, `<prefix>:antibot:<hash>`, `<prefix>:dedup:*`, `<prefix>:window:<replica_id>`) |
| `REDIS_STOPLIST_SYNC_INTERVAL` | `1s` | Максимальный интервал обновления локального снапшота стоп-листа для фильтрации `IsBlocked` |
| `ANTIBOT_CACHE_SIZE` | `100000` | Размер LRU-кэша анти-бота |
| `ANTIBOT_MAX_TOKENS` | `3` | Токенов на пару `(user_id, query)` |
| `ANTIBOT_REFILL_INTERVAL` | `2s` | Интервал восстановления токена |
| `ANTIBOT_TTL` | `5m` | TTL записи в LRU-кэше анти-бота |
| `OTEL_SERVICE_NAME` | `trending-topk` | Имя сервиса в OTel resource |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | пусто | Базовый OTLP/HTTP endpoint коллектора; пусто — трейсинг выключен (no-op) |
| `OTEL_TRACES_SAMPLE_RATIO` | `1.0` | Доля сэмплируемых трейсов `0..1` |

Синтаксически битые и неположительные значения (`getEnvInt`/`getEnvDuration` — не число, не duration, `<= 0`;
`getEnvFloat` — вне `0..1`), а также пустые строковые (`LOG_LEVEL`, `REDIS_KEY_PREFIX`, `OTEL_SERVICE_NAME`)
заменяются значениями по умолчанию. Для `API_RATE_LIMIT_RPS` и `STORAGE_SNAPSHOT_INTERVAL` допустим `0` (выключено):
это читается отдельными хелперами с проверкой неотрицательности. Семантически несовместимая конфигурация, прошедшая
разбор (порт вне `1..65535`, `INTERNAL_PORT` не число/вне диапазона/равен `SERVER_PORT`, cert без key или TLS без
`INTERNAL_PORT`, `INTERNAL_TLS_CA_FILE` без cert/key, отрицательный `API_RATE_LIMIT_RPS`, неположительные
burst/max clients, отрицательный или `< 1s` (при включённом) интервал снапшота, TTL снапшота `<=` интервала,
пустой `REPLICA_ID`; брокер не `host:port`, бакет меньше секунды или не кратен ей, окно меньше бакета или не делится
на бакет нацело, `STORAGE_SHARDS > 64`, нецелевой `CONSUMER_DEDUP_TTL`, пустые/с пробелами по краям `KAFKA_TOPIC`
и `KAFKA_GROUP_ID`, `KAFKA_DLQ_TOPIC == KAFKA_TOPIC` (иначе poison зациклится сам в себя), пробелы в
`KAFKA_DLQ_TOPIC`, некорректный `PEER_URLS`, неположительный `MERGE_TIMEOUT`, некорректный `REDIS_URL` (схема не
`redis`/`rediss` или нет host), некорректный OTLP-endpoint), останавливает старт сервиса с понятной ошибкой.
`KAFKA_BROKERS=a:9092,b:9092` поддерживается — пробелы вокруг адресов обрезаются.

Пример включения авторизации записи стоп-листа:

```bash
API_TOKEN=change-me docker compose up -d --build
curl -X POST http://localhost:8080/api/v1/stoplist/ \
  -H "Authorization: Bearer change-me" \
  -H "Content-Type: application/json" \
  -d '{"word":"spam"}'
```

Ротация без простоя: задайте новый токен в `API_TOKEN`/`API_READ_TOKEN`, а старый — в `API_TOKEN_PREVIOUS`/
`API_READ_TOKEN_PREVIOUS`, перезапустите сервис, переключите клиентов и уберите `*_PREVIOUS`. Read-токен не даёт
права на запись; write-токен по-прежнему может читать стоп-лист. Если задан только read-токен, запись запрещена
(fail-closed), пока не появится write-токен.

### Локальная разработка

```bash
# 1. Поднимаем только инфраструктуру (Kafka, Prometheus, Grafana)
docker compose up -d kafka prometheus grafana

# 2. Создаём топик search_events (идемпотентно, до старта consumer'а)
docker compose run --rm kafka-init

# 3. Запускаем сервис на хосте
go run ./cmd/server

# 4. В отдельном терминале — отправляем тестовые события
go run ./cmd/producer
```

> ⚠️ При запуске сервиса на хосте Prometheus (scrape target `app:8080`) его не видит —
> для сбора метрик используйте полный Docker-стек.

Без `REDIS_URL` локальный запуск использует in-process стоп-лист (`STORAGE_STOPLIST_FILE`) и локальный анти-бот.
Для режима с общим Redis поднимите Redis с проброшенным портом и задайте `REDIS_URL=redis://localhost:6379/0`;
при старте сервис проверяет доступность Redis (`PING`, таймаут 3s) и падает с понятной ошибкой, если он недоступен.

<details>
<summary>Если что-то не поднялось</summary>

```bash
docker compose ps                  # статусы и healthcheck всех сервисов
docker compose logs -f app         # логи приложения
docker compose logs kafka-init     # создался ли топик search_events
docker compose down -v && docker compose up -d --build   # чистый перезапуск
```

</details>

---

## 📁 Структура проекта

```
trending-topk/
├── cmd/
│   ├── server/main.go              # Точка входа, local/Redis storage, Merger, снапшоты окна, OTel, shutdown
│   ├── server/internal_listener.go # TLS/mTLS internal-listener и HTTP-клиент пиров (пул keep-alive)
│   ├── server/main_test.go         # Тесты shutdown, buildStorage, ошибок и обвязки
│   ├── server/internal_listener_test.go # TLS/mTLS конфиг internal-listener и клиента, реальный mTLS-запрос
│   ├── server/p2_run_test.go       # Wiring: internal-listener, rate limit, /ready, graceful shutdown
│   ├── producer/main.go            # Демо-продюсер (батчи, анти-бот 9 accepted / 6 blocked, валидация схемы)
│   ├── loadtest/                   # Нагрузочный генератор HTTP API + тесты
│   └── loadgen/                    # Нагрузочный/soak-генератор Kafka-потока (дубли, poison, hot-query) + тесты
├── internal/
│   ├── api/
│   │   ├── handler.go              # Роуты public/internal, Bearer auth, /ready, опция GlobalTop
│   │   ├── ratelimit.go            # Token-bucket rate limit для /api/v1/* (Bearer/IP), 429 + Retry-After
│   │   ├── trending.go             # GET /api/v1/trending (локальный или глобальный merge top-K)
│   │   ├── internal_top.go         # GET /internal/top?limit=N — локальный top реплики для пиров
│   │   ├── stoplist.go             # CRUD /api/v1/stoplist/ (лимит тела 4KB)
│   │   ├── openapi.go              # Встроенная OpenAPI-спека GET /openapi.yaml
│   │   ├── openapi.yaml            # Спецификация OpenAPI 3.1.0
│   │   ├── pprof.go                # Опциональный /debug/pprof/* под write-токеном
│   │   ├── middleware.go           # Request ID, JSON access-log, recoverer, CORS
│   │   ├── metrics_middleware.go   # Prometheus middleware + in-flight gauge
│   │   └── *_test.go               # HTTP, middleware, internal/top, /ready, rate limit и изоляция роутов
│   ├── cluster/
│   │   ├── merger.go               # Merger: fan-out к PEER_URLS, timeout, sum/sort/limit, partial
│   │   └── merger_test.go          # merge, суммы, сортировка, ошибки/таймауты/невалидный ответ, метрики
│   ├── config/
│   │   ├── config.go               # Env-конфигурация (CSV брокеры, OTel, лимиты) и валидация
│   │   └── config_test.go
│   ├── consumer/
│   │   ├── kafka.go                # Consumer: FetchMessage + commit после обработки/DLQ, lag-метрики
│   │   ├── dlq.go                  # DeadLetter, Kafka DLQ publisher (Payload base64 без потерь)
│   │   ├── dedup.go                # DedupStore: локальный LRU или Redis SET NX EX
│   │   ├── dlq_test.go             # DLQ success/failure, commit semantics, retries
│   │   ├── dedup_test.go           # LRU, Redis между репликами/рестартом, TTL, fail-open
│   │   ├── kafka_test.go           # Тесты цикла, handleMessage и дедупликации
│   │   ├── kafka_bench_test.go     # Бенчмарки handleMessage (unique/duplicate)
│   │   └── kafka_fuzz_test.go      # Fuzz raw/normalized сообщений consumer'а
│   ├── integration/
│   │   ├── pipeline_test.go        # Compose E2E Kafka -> consumer -> API + DLQ/dedup (тег integration)
│   │   ├── cluster_test.go         # E2E реплик: hash-партиции, disjoint top, merge, изоляция /internal/top
│   │   ├── chaos_test.go           # E2E остановки реплики во время потока: partial, peer_up=0, API жив
│   │   └── snapshot_test.go        # E2E прогрева окна: периодический снапшот в Redis -> рестарт -> restore
│   ├── observability/
│   │   ├── logger.go               # JSON slog-логгер по LOG_LEVEL
│   │   └── tracing.go              # Опциональный OTLP/HTTP экспорт трейсов
│   ├── metrics/metrics.go          # Определения 42 Prometheus-метрик
│   ├── models/event.go             # Контракт SearchEvent (включая event_id)
│   └── storage/
│       ├── storage.go              # Интерфейсы TrendingStorage/StopListStore/AntiBotLimiter, Options, Dependencies
│       ├── sharded.go              # ShardedStorage: роутинг hash(query) (FNV-1a) и merge top-K
│       ├── ring_buffer.go          # Sliding window + aggregator + лимиты + кэш top-K
│       ├── window_snapshot.go      # Снапшот/восстановление окна в Redis (per-replica) + Manager
│       ├── stoplist.go             # Локальный стоп-лист + атомарная JSON-персистентность
│       ├── antibot.go              # Локальный Token Bucket + LRU
│       ├── redis_stoplist.go       # Redis SET стоп-листа + снапшот и consistency-модель
│       ├── redis_antibot.go        # Redis Lua Token Bucket (общий лимит между репликами)
│       ├── ring_buffer_property_test.go # Property/fuzz-инварианты скользящего окна
│       ├── *_test.go               # Unit- и miniredis-тесты (включая sharded_test.go)
│       └── *_bench_test.go         # Бенчмарки
├── scripts/
│   └── smoke.sh                    # Smoke: демо-продюсер, accepted/blocked, /api/v1/trending
├── schemas/
│   ├── search_event.v1.json        # JSON Schema draft 2020-12 контракта search_events
│   ├── registry.json               # Манифест registry: subject, версия, compatibility BACKWARD
│   ├── registry.go                 # Встроенные схема/манифест, LoadRegistry, ValidateSearchEvent
│   └── examples/search_event.valid.json
├── deploy/
│   ├── helm/trending-topk/         # Helm-чарт: Deployment, Service 8080/8081, ConfigMap, Secret, probes, TLS
│   └── README.md                   # Инструкции Helm, Alertmanager, TLS/mTLS и проверки
├── monitoring/
│   ├── prometheus.yml              # Конфиг Prometheus + rule_files + alertmanager:9093
│   ├── alertmanager.yml            # Alertmanager (receiver null, примеры Telegram/Slack, group_by)
│   ├── alerts.yml                  # 15 алертов (down, latency, 5xx, cache, lag, anti-bot, DLQ, dedup, queue, merge)
│   └── grafana/provisioning/       # Auto-provisioned datasources & dashboards
├── docs/
│   ├── adr/0001-architecture-and-consistency.md # ADR по in-memory окну, шардам и Redis
│   ├── adr/0002-write-path-reliability.md       # ADR по DLQ, Redis-дедупликации и lag-метрикам
│   ├── adr/0003-horizontal-scaling.md           # ADR по Kafka-партициям, репликам и сетевому merge
│   ├── adr/0004-window-snapshot-warmup.md       # ADR по снапшотам/прогреву окна и ограничениям
│   ├── adr/0005-operational-readiness.md        # ADR по internal-listener/mTLS, /ready, rate limit, schema, Helm
│   └── screenshots/               # Скриншоты для README
├── LICENSE                         # MIT License
├── Dockerfile                      # Multi-stage сборка (образы закреплены по digest)
├── .dockerignore                   # Исключения для docker build context
├── docker-compose.yml              # Kafka KRaft + Redis + app + Prometheus + Alertmanager + Grafana
├── docker-compose.cluster.yml      # Override: app-a/app-b с PEER_URLS на internal-listener :8081
├── .golangci.yml                   # Конфиг golangci-lint v2
├── Makefile                        # build, test, test-fuzz, lint, docker-up, demo, loadtest...
├── .github/workflows/ci.yml        # CI: fmt/build/vet/lint/race + compose build/integration/smoke/promtool/load
├── go.mod
└── README.md
```

---

## 🏗 Архитектура

```mermaid
flowchart LR
    S[Producer] -->|search_events| K[Kafka Consumer]

    subgraph TrendingService["Trending Service (один процесс)"]
        K --> R{"hash(query) %<br/>STORAGE_SHARDS"}
        R --> S0["Shard 0<br/>Ring Buffer + Aggregator + Cache"]
        R --> SN["Shard N<br/>Ring Buffer + Aggregator + Cache"]
        SL["StopListStore<br/>локальный файл или Redis"] --> S0
        AB["AntiBotLimiter<br/>LRU или Redis Lua"] --> S0
        SL --> SN
        AB --> SN
        S0 --> M["Merge top-K<br/>(sum count, sort)"]
        SN --> M
        M --> CACHE["TTL cache 500ms"]
        CACHE --> API["HTTP API /api/v1/trending"]
    end

    RD[(Redis)] -.->|REDIS_URL| SL
    RD -.->|REDIS_URL| AB

    subgraph Observability
        PM[Prometheus]
        GF[Grafana]
    end

    API -->|/metrics| PM
    GF --> PM
```

### Основные компоненты

| Компонент                    | Назначение                                                                 |
|------------------------------|----------------------------------------------------------------------------|
| **Kafka Consumer**           | Читает поток событий с батчингом и graceful shutdown; в кластере делит партиции по `KAFKA_GROUP_ID` |
| **ShardedStorage**           | `STORAGE_SHARDS` RingBuffer-шардов, роутинг по FNV-1a `hash(query)`; merge top-K |
| **Cluster Merger**           | При `PEER_URLS`: параллельно опрашивает `/internal/top` пиров, суммирует count, сортирует и обрезает limit; при сбое пира — `partial` |
| **Ring Buffer (шард)**       | 300 односекундных бакетов = 5-минутное окно; агрегатор и TTL-кэш на шард   |
| **Global Aggregator**        | Precomputed счётчики шарда для O(1) чтения топа                            |
| **Cache**                    | TTL 500ms + single-flight rebuild на шард                                  |
| **Anti-Bot**                 | Локальный Token Bucket + LRU или Redis Lua-скрипт (общий лимит реплик)    |
| **Stop-List**                | Локальный JSON-файл/память или Redis SET (разделяется между репликами)    |
| **Redis (опционально)**      | `REDIS_URL`: стоп-лист, анти-бот, дедупликация `event_id`, per-replica снапшоты окна (прогрев на старте); горячее окно остаётся in-memory |

---

## 📦 Контракт данных (payload)

Формат сообщения в Kafka-топике `search_events`:

```json
{
  "query": "iphone 17",
  "timestamp": 1716800000000,
  "user_id": "usr_8a3f2b1c",
  "event_id": "evt_8a3f2b1c"
}
```

### Обоснование полей

| Поле        | Тип               | Зачем нужно                                                                                                                                                                                                                                         |
|-------------|-------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `query`     | `string`          | Основной объект агрегации — сам поисковый запрос                                                                                                                                                                                                    |
| `timestamp` | `int64` (Unix ms) | Позволяет корректно строить скользящее окно и обрабатывать **out-of-order** события из Kafka (partition rebalance, задержки сети). Не полагаемся на `kafka.Message.Time`, т.к. он отражает момент записи в топик, а не момент действия пользователя |
| `user_id`   | `string`          | Необходим для **анти-бота**: связка `(user_id, query)` позволяет отследить аномальную активность конкретного пользователя и отфильтровать накрутки. Без этого поля защититься от таргетированных атак невозможно. Пустой `user_id` допустим: такие события не лимитируются анти-ботом (стабильного идентификатора нет) |
| `event_id`  | `string` (optional) | Ключ идемпотентности для at-least-once доставки Kafka. Consumer проверяет маркер до обработки, а записывает его только после успешного commit offset (Redis `SET NX EX` или локальный LRU `CONSUMER_DEDUP_CACHE_SIZE`), поэтому падение до commit приводит к повторной доставке, а не к потере события. Повторы отбрасываются со статусом `duplicate`. События без `event_id` обрабатываются как раньше |

### Schema registry и версионирование контракта

Версионируемый контракт payload лежит в репозитории (без внешнего Confluent Schema Registry):

- `schemas/search_event.v1.json` — JSON Schema draft 2020-12: объект со строгими полями
  (`additionalProperties: false`), обязательные `query` (1..256 символов), `timestamp` (целое `>= 1`),
  `user_id` (строка до 256 символов, пустая допустима), опциональный `event_id` (строка до 256 символов).
- `schemas/registry.json` — манифест: `schema_id=search_event`, `version=1`, subject `search_events-value`,
  формат `json-schema-2020-12`, compatibility `BACKWARD`.
- Go-пакет `schemas` встраивает оба файла: `LoadRegistry`, `SearchEventSchemaV1`, `RegistryJSON`,
  `ValidateSearchEvent`. `cmd/producer` валидирует payload до записи в Kafka.

Consumer по-прежнему применяет рантайм-нормализацию (например, `timestamp <= 0` → текущее время, отсутствие
`user_id` допустимо) и отправляет невалидные сообщения в DLQ; строгая схема — канонический контракт новых
продюсеров, а не замена защитному DLQ-пути. Ограничения: `ValidateSearchEvent` принимает `timestamp` только в
десятичной целочисленной записи, а длину `query` считает в символах Unicode (consumer проверяет лимит в байтах);
автоматической проверки обратной совместимости нет — политика `BACKWARD` задекларирована в манифесте.

### Почему **нет** `session_id` / `ip`?

Для MVP достаточно `user_id`. В production-версии можно добавить `session_id` для борьбы с неавторизованными ботами
и `ip` для сетевых rate-limiter'ов, но это усложнит контракт и увеличит объём данных в Kafka.

---

## 🔌 API

Общие правила:

- Каждый ответ содержит заголовок `X-Request-ID`: валидный входящий (1..64 символа `[A-Za-z0-9._:-]`)
  переиспользуется, иначе генерируется сервером. ID пишется в JSON access-лог и в тело ошибки.
- Ошибки возвращаются единым JSON: `{"error":"...","request_id":"..."}`.
- Включён CORS (`CORS_ALLOWED_ORIGIN`, по умолчанию `*`): для запросов с `Origin` выставляются
  `Access-Control-Allow-Origin` и `Access-Control-Expose-Headers: X-Request-ID`; preflight `OPTIONS`
  отвечает `204`, для неразрешённого origin — `403`. Пустое значение отключает CORS.
- Машиночитаемая спецификация: `GET /openapi.yaml` (OpenAPI 3.1.0).
- Доступ к pprof (`/debug/pprof/*`) появляется только при `ENABLE_PPROF=true` и защищён write-токеном,
  если он задан.
- Два listener'а: публичный `SERVER_PORT` (`8080`) обслуживает API, `/health`, `/ready`, `/metrics`,
  `/openapi.yaml` и pprof; отдельный internal-listener `INTERNAL_PORT` (`8081`) — только `GET /internal/top`
  и `GET /health`. На публичном порту `/internal/top` возвращает `404`.
- Rate limiting (`API_RATE_LIMIT_RPS > 0`) применяется к путям с префиксом `/api/v1/` по ключу Bearer-токена
  (если передан) или IP клиента. При исчерпании token bucket возвращается `429` JSON и заголовок `Retry-After`
  (целое число секунд, округление вверх); `/health`, `/ready`, `/metrics`, `/openapi.yaml` не лимитируются.

### `GET /api/v1/trending?limit=N`

Возвращает топ-N популярных запросов за последние 5 минут. В single-node режиме (`PEER_URLS` пуст) читается
локальное окно процесса. В кластерном режиме топ собирается сетевым merge: локальный top и ответы пиров
суммируются по `query`, сортируются по `count desc, query asc` и обрезаются до `limit`.

**Параметры:**

- `limit` (query, optional) — количество результатов. По умолчанию `10`; значения больше `100` обрезаются до `100`;
  нечисловые значения и `< 1` возвращают `400`.

**Коды ответа:**

| Код | Тело | Когда |
|-----|------|-------|
| `200` | JSON | успех (в кластерном режиме возможен `partial: true`) |
| `400` | `Invalid limit parameter` | `limit` не число или `< 1` |
| `429` | `Too Many Requests` + `Retry-After` | превышен `API_RATE_LIMIT_RPS`/burst для ключа клиента |

**Пример запроса:**

```bash
curl "http://localhost:8080/api/v1/trending?limit=5"
```

**Пример ответа:**

```json
{
  "queries": [
    "iphone 17",
    "кроссовки nike",
    "ноутбук asus",
    "наушники airpods",
    "кроссовки adidas"
  ],
  "count": 5
}
```

В кластерном режиме при ошибке/таймауте хотя бы одного пира ответ остаётся `200` с частичным топом по живым
репликам и полем `"partial": true` (в нормальном ответе поле отсутствует):

```json
{
  "queries": ["iphone 17", "кроссовки nike"],
  "count": 2,
  "partial": true
}
```

**Пример ошибки:**

```bash
curl -i "http://localhost:8080/api/v1/trending?limit=abc"
# HTTP/1.1 400 Bad Request
# Content-Type: application/json
#
# {"error":"Invalid limit parameter","request_id":"6f4a68da27b5bc46d829b49e3ad6ff4e"}
```

### `GET /internal/top?limit=N` (только internal-listener)

Внутренний эндпоинт для сетевого merge: возвращает **локальный** top реплики с абсолютными счётчиками и не
опрашивает других пиров (чтобы исключить рекурсию). Используется `Merger` других реплик. Доступен только на
internal-listener (`INTERNAL_PORT`, по умолчанию `8081`); публичный порт на `/internal/top` отвечает `404`.

- `limit` (optional) — по умолчанию `100`, максимум `10000`; нечисловое значение или `< 1` → `400`.
- Если задан `INTERNAL_TOKEN`, требуется заголовок `Authorization: Bearer <token>`, иначе `401` с
  `WWW-Authenticate: Bearer realm="trending-topk-internal"`. Без токена эндпоинт открыт (рекомендуется задавать
  токен и/или закрывать его на уровне сети/ingress).
- Опционально internal-listener работает по TLS (`INTERNAL_TLS_CERT_FILE`/`INTERNAL_TLS_KEY_FILE`) и mTLS
  (`INTERNAL_TLS_CA_FILE`); те же cert/key/CA использует HTTP-клиент Merger для запросов к пирам.
- На internal-listener также доступен `GET /health` (без `/ready`).

```json
{
  "queries": [
    {"query": "iphone 17", "count": 42},
    {"query": "кроссовки nike", "count": 17}
  ],
  "count": 2
}
```

### `/api/v1/stoplist/` и `/api/v1/stoplist`

CRUD стоп-листа. Оба варианта пути — со слешем на конце и без — работают одинаково.

Если задан `API_TOKEN` (или `API_TOKEN_PREVIOUS`), методы `POST` и `DELETE` требуют
`Authorization: Bearer <token>` одного из write-токенов. `GET` остаётся публичным, пока не задан
`API_READ_TOKEN`/`API_READ_TOKEN_PREVIOUS`: тогда для чтения нужен read- или write-токен. При отсутствии
или неверном токене возвращается `401` с `WWW-Authenticate: Bearer` и JSON-ошибкой. Тело `POST`/`DELETE`
ограничено 4096 байтами (`413` при превышении).

#### `GET /api/v1/stoplist/`

Возвращает текущий стоп-лист (слова отсортированы по алфавиту).

**Пример запроса:**

```bash
curl http://localhost:8080/api/v1/stoplist/
```

**Пример ответа:**

```json
{
  "words": [
    "реклама",
    "спам"
  ],
  "count": 2
}
```

#### `POST /api/v1/stoplist/`

Добавляет слово в стоп-лист.

**Пример запроса (если `API_TOKEN` задан, добавьте заголовок Authorization):**

```bash
curl -X POST http://localhost:8080/api/v1/stoplist/ \
  -H "Content-Type: application/json" \
  -d '{"word": "нежелательное_слово"}'
```

**Пример ответа:**

```json
{
  "message": "Слово добавлено в стоп-лист",
  "word": "нежелательное_слово"
}
```

#### `DELETE /api/v1/stoplist/`

Удаляет слово из стоп-листа.

**Пример запроса:**

```bash
curl -X DELETE http://localhost:8080/api/v1/stoplist/ \
  -H "Content-Type: application/json" \
  -d '{"word": "нежелательное_слово"}'
```

**Пример ответа:**

```json
{
  "message": "Слово удалено из стоп-листа",
  "word": "нежелательное_слово"
}
```

**Коды ответа (stoplist):**

| Метод | Код | Когда |
|-------|-----|-------|
| `GET` | `200` | слово(а) доступны (публично или с валидным read/write-токеном) |
| `POST` | `201` | слово добавлено |
| `DELETE` | `200` | слово удалено (идемпотентно) |
| `GET` | `401` | задан read-токен, а Bearer отсутствует/неверен |
| `POST` / `DELETE` | `400` | пустое слово или невалидный JSON |
| `POST` / `DELETE` | `401` | настроен write-токен (или только read-токен), а Bearer write-токена отсутствует/неверен |
| `POST` / `DELETE` | `413` | тело запроса больше 4096 байт |

Слова тримятся по краям; повторные `POST`/`DELETE` не возвращают ошибку. Если задан `STORAGE_STOPLIST_FILE`,
изменения атомарно сохраняются на диск и загружаются при следующем старте.

### `GET /ready`

Readiness-проба публичного API. В Redis-режиме проверяет доступность Redis (`PING` с таймаутом 2s через
`Ready(ctx)` хранилища); в локальном режиме всегда готов. Не проверяет lag/назначение партиций Kafka и не
лимитируется rate limiter'ом.

**Пример запроса:**

```bash
curl -i http://localhost:8080/ready
```

**Ответы:**

| Код | Тело | Когда |
|-----|------|-------|
| `200` | `OK` | хранилище готово |
| `503` | `{"error":"Not ready","request_id":"..."}` | проверка готовности вернула ошибку/таймаут |

### `GET /health`

Liveness-проба: возвращает `OK`, если процесс обслуживает HTTP; не зависит от Redis/Kafka. Доступна и на
публичном, и на internal-listener.

**Пример запроса:**

```bash
curl http://localhost:8080/health
curl http://localhost:8081/health
```

**Ответ:** `OK`

### `GET /metrics`

Prometheus-метрики сервиса.

**Пример запроса:**

```bash
curl http://localhost:8080/metrics | grep trending_
```

### `GET /openapi.yaml`

Встроенная OpenAPI 3.1.0 спецификация (`internal/api/openapi.yaml`) с `Content-Type: application/yaml`.

### `GET /debug/pprof/*` (опционально)

Включается `ENABLE_PPROF=true`. Доступны стандартные профили `goroutine`, `heap`, `allocs`, `threadcreate`,
`block`, `mutex`, `cpu` (`/debug/pprof/profile?seconds=N`) и `trace`. При заданном `API_TOKEN` требуется
write-Bearer-токен. `runtime.SetMutexProfileFraction(5)` и `SetBlockProfileRate(1)` включаются только вместе с pprof.

---

## 🎭 Бизнес-логика

### 1. Стоп-лист (Stop-List)

Реализован как `map[string]bool` с `sync.RWMutex` и опциональной атомарной записью в JSON-файл. Фильтрация происходит
**до** захвата мьютекса хранилища — это снижает lock contention на горячем пути.

```
SearchEvent → IsBlocked(query)? 
              ├─ Yes → drop + counter
              └─ No  → continue to storage
```

**Поведение:**

- Case-sensitive (как и поиск)
- Точное совпадение (без regex/подстрок) — для производительности
- Применяется ко всем входящим событиям, а не только к API
- При `STORAGE_STOPLIST_FILE` список загружается при старте, а изменения пишутся атомарно (`temp + fsync + rename`)
  без блокировки `IsBlocked` на время диска
- Изменения через API защищены Bearer-токеном, если задан `API_TOKEN`; поддержана ротация (`API_TOKEN_PREVIOUS`)
  и read-only роль (`API_READ_TOKEN`/`API_READ_TOKEN_PREVIOUS`) для чтения
- Ограничения хранилища: `query` длиннее `STORAGE_MAX_QUERY_LENGTH` отбрасывается (`query_too_long`) ещё до
  анти-бота и LRU; новые уникальные `query` сверх `STORAGE_MAX_UNIQUE_QUERIES` в окне отбрасываются
  (`cardinality_exceeded`) — это ограничивает память и кардинальность под вредоносным потоком

### 2. Анти-бот (Anti-Bot)

Реализован через алгоритм **Token Bucket** с персистентностью в **LRU-кэше с TTL**.

**Принцип работы:**

- На каждую пару `(user_id, query)` заводится корзина с `maxTokens=3` токенами
- Один токен восстанавливается каждые `2 секунды` (человек может повторить поиск несколько раз подряд, бот с машинной частотой — нет)
- Если корзина пуста — запрос отфильтровывается
- LRU-кэш ограничен **100,000 записями** с TTL 5 минут
- Параметры настраиваются через env: `ANTIBOT_MAX_TOKENS`, `ANTIBOT_REFILL_INTERVAL`, `ANTIBOT_CACHE_SIZE`, `ANTIBOT_TTL`
- События с пустым `user_id` не лимитируются и не засоряют кэш

**Защита от:**

- ✅ Накрутки одного запроса одним пользователем
- ✅ Парсеров с ограниченным пулом ID
- ✅ DDoS-атак (LRU лимит защищает от OOM)

---

## ⚖️ Trade-offs и обоснование решений

### 🔴 Критичные архитектурные решения

| Решение                                      | Альтернативы                                   | Почему выбрано именно это                                                                                                                           |
|----------------------------------------------|------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------|
| **In-memory без БД**                         | Redis, PostgreSQL, ClickHouse                  | Требование «максимальной скорости» чтения + «чтений в 10-50 раз больше» исключает поход в сеть. In-memory даёт ~100ns на чтение против ~1ms у Redis |
| **Ring Buffer с 1-секундной гранулярностью** | Linked list всех событий, Min-heap с таймерами | Жертвуем миллисекундной точностью ради O(1) очистки устаревших данных. 300 бакетов × средний размер ≈ 5MB памяти при любом трафике                  |
| **Global Aggregator (precomputed)**          | Пересчёт топа на каждый запрос                 | `GetTop()` из кэша: **104 ns/op** vs ~400 μs при полном пересчёте. Платим памятью (map[string]int) за скорость чтения                               |
| **Cache TTL 500ms**                          | Без кэша / Write-through cache                 | При 10K RPS это снижает нагрузку на `rebuildCache()` в 5000 раз. 500ms — невидимая для пользователя задержка актуальности виджета                   |
| **Token Bucket вместо Fixed Window**         | Fixed Window, Sliding Window Log               | Token Bucket даёт плавную деградацию без «эффекта границы окна». LRU защищает от OOM при DDoS                                                       |
| **Kafka без Zookeeper (KRaft)**              | Kafka + Zookeeper                              | Упрощает инфраструктуру: один контейнер вместо двух. KRaft — современный стандарт для Kafka 3.x+                                                    |
| **chi вместо Gin/Echo**                      | Gin, Echo, Fiber                               | Идиоматичный, легковесный, использует только стандартную библиотеку `net/http`. Меньше магии — проще отладка                                        |
| **segmentio/kafka-go без CGO**               | confluent-kafka-go                             | Нет зависимости от librdkafka, проще деплой. Производительности хватает с запасом                                                                   |

### 🟡 Выявленные проблемы в продуктовой постановке

1. **«Топ за последние 5 минут» + out-of-order события**
    - **Проблема:** Kafka не гарантирует порядок между партициями, а сетевые задержки могут приносить «старые» события
    - **Решение:** Храним `currentBucket` и корректно обрабатываем события из прошлого (в пределах окна) и отбрасываем
      слишком старые. `timestamp` из будущего (> 60 с) клампится к текущему времени в consumer'е, а скачок больше
      размера окна в `storage.Add` сбрасывает окно целиком (O(1) вместо цикла по секундам под мьютексом)

2. **«Конкуренты генерируют аномальные всплески»**
    - **Проблема:** Неясно, по какому именно идентификатору детектировать аномалии
    - **Решение:** Ввели в контракт `user_id` + Token Bucket. Дополнительно можно добавить Query Velocity Limit (
      ограничение скорости поступления запроса глобально)

3. **«Виджет на главной странице» → холодный старт**
    - **Проблема:** При старте сервиса окно пустое — виджет будет показывать «пустоту» до 5 минут
    - **Решение:** Accept as is. В production можно добавить bootstrap из clickhouse/s3 для быстрого прогрева

4. **Стоп-лист не имеет версионности**
    - **Проблема:** При ошибочном удалении слова нельзя откатиться
    - **Решение:** Для MVP достаточно. В production нужен audit log + версионность (event sourcing)

---

## ⚡ Производительность

Измерения проводились на **Intel Core i5-9300HF @ 2.40GHz** через `go test -bench` и нагрузочный тест против
Docker-стека.

### Unit Benchmarks

#### Ring Buffer (ядро системы)

| Benchmark                           | ns/op   | ops/sec  | Allocations      |
|-------------------------------------|---------|----------|------------------|
| `Add (single)`                      | 443     | 2.3M     | 1 alloc, 24 B    |
| `Add (parallel, 8 cores)`           | 751     | **1.3M** | 3 allocs, 50 B   |
| `GetTop Cached (parallel, 8 cores)` | **122** | **8.2M** | 1 alloc, 160 B   |
| `GetTop Cached (single)`            | 244     | 4.1M     | 1 alloc, 160 B   |
| `GetTop Rebuild`                    | 478,000 | 2.1K     | 11 allocs, 80 KB |

#### AntiBot (Token Bucket + LRU)

| Benchmark                   | ns/op  | ops/sec |
|-----------------------------|--------|---------|
| `Allow (first request)`     | 1,889  | 530K    |
| `Allow (cached hit)`        | 288    | 3.5M    |
| `Allow (blocked)`           | 293    | 3.4M    |
| `Allow (parallel, 8 cores)` | 635    | 1.6M    |

#### StopList

| Benchmark                       | ns/op | ops/sec |
|---------------------------------|-------|---------|
| `IsBlocked (hit)`               | 35.9  | 27.8M   |
| `IsBlocked (miss)`              | 38.7  | 25.9M   |
| `IsBlocked (parallel, 8 cores)` | 81.8  | 12.2M   |

#### Consumer `handleMessage` (JSON + валидация + dedup LRU + storage)

| Benchmark                                  | ns/op | ops/sec | Allocations    |
|--------------------------------------------|-------|---------|----------------|
| `BenchmarkHandleMessage_DedupUnique`       | 4,071 | 246K    | 8 allocs, 444 B |
| `BenchmarkHandleMessage_DedupDuplicate`    | 2,885 | 347K    | 7 allocs, 320 B |

Дубликаты дешевле: после JSON-декодирования и проверки `event_id` LRU-hit не доходит до `storage.Add` и
инкрементирует `dedup_cache_hits_total`; уникальные события проходят полный путь miss + вставка + `Add`.

### Ключевые выводы

1. **Чтение (`GetTop`) масштабируется по ядрам** благодаря `sync.RWMutex` и кэшу. Это критично для сценария
   «чтений в 50 раз больше записей».
2. **Запись (`Add`) не масштабируется** — bottleneck в глобальном `sync.Mutex`. Это компромисс ради простоты
   инкрементального агрегатора. 1.3M ops/sec на 8 ядрах — избыточно для большинства сценариев (Kafka consumer
   обычно работает в 1 горутину на партицию).
3. **StopList практически бесплатный** — 36ns/op, что на порядок быстрее самой операции `Add`.
4. **`rebuildCache` тяжёлый (~478μs), но редкий** — благодаря cacheTTL 500ms он происходит максимум 2 раза в секунду
   на инстанс, не влияя на общую латенсию.

### Нагрузочный тест и pprof

Замеры сделаны на одной машине (Docker Engine, 8 CPU, 16 ГБ RAM) в изолированном compose-проекте. Перед каждым
HTTP-замером отправлялся одинаковый `loadgen`-поток (3с: valid/дубли/poison, `hot-query="iphone 17"`,
`hot-share=0.7`, 1000 query), затем `cmd/loadtest` 8 секунд, concurrency=100, URL
`/api/v1/trending?limit=10`. Если не указано иное — `LOG_LEVEL=warn`.

#### До/после mitigation для access-лога (`ENABLE_PPROF=true`, 1 реплика)

| Режим | Запросов / RPS | p50 / p95 / p99 | max | CPU `Syscall6` | `RequestLogger` cum | mutex delay top |
|-------|----------------|-----------------|-----|----------------|---------------------|-----------------|
| `LOG_LEVEL=info` (до) | 141 930 / 17 731.9 req/s | 4.62 / 12.45 / 18.87 ms | 51.56 ms | 21.60% | 41.52% (8.15s из 19.63s) | 89.87s (98.68%) — `slog.(*commonHandler).handle` |
| `LOG_LEVEL=warn` (после) | 167 914 / 20 986.3 req/s | 3.70 / 11.43 / 15.62 ms | 64.34 ms | 23.39% | 35.26% (7.01s из 19.88s) | 2.26s (64.38%) |

Вывод: синхронный JSON access-лог на каждый запрос сериализовал горутины на мьютексе `slog` (98.68% delay в
mutex-профиле). После проверки `logger.Enabled` до сборки атрибутов и перевода служебных путей на `debug` при
`LOG_LEVEL=warn` mutex-вклад упал с 89.9s до 2.3s за сопоставимое окно, RPS вырос примерно на 18%, p99 — с 18.9 до
15.6 ms. При `pprof` включённых профилях (mutex/block) и `LOG_LEVEL=info` цифры хуже; для продакшена рекомендуется
`LOG_LEVEL=warn`/`error` и включать pprof только на время диагностики. Замеры без pprof (таблица ниже) дают
~20.8k req/s на реплику.

#### Масштабирование чтения: 1 / 2 / 4 реплики

| Репликация | Запросов / RPS | p50 / p95 / p99 | max | merge-метрики |
|------------|----------------|-----------------|-----|---------------|
| 1 реплика (single-node, без fan-out) | 166 637 / 20 825.3 req/s | 3.68 / 11.50 / 16.59 ms | 86.51 ms | — |
| 2 реплики (запрос на `app-a`) | 73 942 / 9 233.7 req/s | 9.42 / 21.91 / 30.82 ms | 189.67 ms | `peer_up=1`, `partial_results_total=0` |
| 4 реплики (запрос на `app-a`) | 38 312 / 4 787.5 req/s | 19.32 / 38.27 / 50.02 ms | 106.96 ms | 3 пира `peer_up=1`, `partial_results_total=0` |

Почему один HTTP-клиент видит меньше RPS при росте числа реплик: каждый запрос к `/api/v1/trending` делает
fan-out к `N-1` пирам (HTTP + JSON + merge), поэтому на фиксированных 8 CPU суммарная работа на запрос растёт.
Агрегированная ёмкость чтения кластера масштабируется примерно линейно числу реплик: 2×9.2k ≈ 18.5k, 4×4.8k ≈ 19.2k
req/s — то есть горизонтальный кластер даёт доступность и распределение партиций, но не бесплатный прирост
throughput на тех же ядрах. В первом прогоне 2 реплик с дефолтным пулом HTTP-соединений
(`MaxIdleConnsPerHost=2`) было только 26 164 запроса / 3 263 req/s (p50 17.21ms, p95 98.2ms, p99 271.4ms);
увеличение пула (`MaxIdleConnsPerHost=100`, `MaxIdleConns=200`) и игнорирование отмены родительского контекста
(обрыв клиента/`loadtest` в конце прогона) как ошибки пира подняло 2-репликовый результат до 9 233.7 req/s
(×2.8) и убрало ложные `partial`/`peer_up=0` из метрик.

#### Hot-query сценарий и soak (`loadgen` + параллельный HTTP loadtest)

`loadgen` 12с с `-rate 1000 -hot-query "iphone 17" -hot-share 0.7 -queries 1000 -users 5000 -duplicate-rate 0.05
-poison-rate 0.01` параллельно с `loadtest` 10с, concurrency=100:

- `loadgen`: `generated=3478 valid=3441 duplicates=158 poison=37 sent=3636 errors=0 rate=298.0 msg/s` (фактический
  темп ниже заданного из-за синхронной записи батчей в Kafka на этой машине; важно, что поток шёл одновременно с
  нагрузкой на API).
- `loadtest`: 198 952 запроса, 19 892.1 req/s, 0 ошибок, p50 3.78ms, p95 12.46ms, p99 18.77ms, max 43.21ms.
- Топ после прогона возглавил `iphone 17` (`{"queries":["iphone 17","loadq-0385",...]}`), метрики:
  `events_processed_total{status="accepted"}=6268`, `duplicate=303`, `invalid_json=24`, `invalid_query=40`,
  `dedup_errors_total=0`, `dlq_publish_errors_total=0`, `kafka_partition_lag_errors_total=0`.

#### Прогрев окна из снапшота (E2E)

После нагрузки снапшот сохранился в Redis: ключ `trending-topk:window:trending-topk`, размер 4 840 байт, TTL 896с
(интервал 10с, TTL 15m). После graceful stop/start реплики: `trending_window_snapshot_total{result="restored"} 1`,
`trending_window_snapshot_restored_queries 231`, API сразу отдаёт непустой топ (`iphone 17` на первом месте).
Счётчики соседних позиций могут немного отличаться: окно сдвинулось во времени, а события после последнего
снапшота теряются (см. ограничения и [ADR-0004](docs/adr/0004-window-snapshot-warmup.md)).

> Цифры зависят от CPU/ресурсов контейнера, фоновой нагрузки и включённого профилирования; замеры выше — ориентир
> для сравнения изменений, а не SLA.

---

## 📊 Мониторинг

Сервис экспортирует **42 метрики Prometheus**, сгруппированных по назначению.

### Business-метрики

- `trending_events_processed_total{status}` — статусы обработки: `accepted`, `duplicate`,
  `blocked_stoplist`, `blocked_antibot`, `outdated`, `invalid_query`, `invalid_json`,
  `query_too_long` (длиннее `STORAGE_MAX_QUERY_LENGTH`), `cardinality_exceeded` (лимит уникальных query в окне)
- `trending_antibot_blocked_total` — счётчик отфильтрованных анти-ботом запросов
- `trending_dedup_cache_hits_total` / `trending_dedup_cache_misses_total` — попадания/промахи дедупликации
- `trending_dedup_errors_total` — ошибки внешнего хранилища дедупликации (fail-open)
- `trending_dlq_messages_total{reason}` — poison-сообщения, опубликованные в DLQ (`invalid_json`, `invalid_query`)
- `trending_dlq_publish_errors_total` — ошибки публикации в DLQ (consumer останавливается без commit offset)

### Performance-метрики

- `trending_api_request_duration_seconds{method,path,status}` — гистограмма латенсии API (бакеты от 500мкс)
- `trending_api_requests_total{method,path,status}` — общее количество HTTP-запросов
- `trending_api_in_flight_requests` — gauge одновременно обрабатываемых HTTP-запросов (конкурентность)
- `trending_consumer_processing_duration_seconds` — время обработки одного Kafka-сообщения
- `trending_kafka_message_lag_seconds` — отставание от реального времени
- `trending_kafka_consumer_lag_messages` — суммарный lag группы по точным per-partition данным (high watermark минус committed offset); при ошибке запроса Kafka остаётся оценка `Reader.Stats().Lag`
- `trending_kafka_partition_lag_messages{topic,partition}` / `trending_kafka_partition_high_watermark{topic,partition}` / `trending_kafka_partition_committed_offset{topic,partition}` — точный lag, high watermark и committed offset по каждой партиции (5с период)
- `trending_kafka_partition_lag_errors_total` — ошибки запросов точного lag
- `trending_kafka_consumer_queue_length` / `_queue_capacity` — заполнение внутренней очереди reader'а
- `trending_kafka_consumer_fetches_total` / `_messages_total` / `_fetch_errors_total` / `_rebalances_total` — активность consumer group
- `trending_cache_rebuild_duration_seconds` — время самой тяжёлой операции
- `trending_merge_requests_total{peer,status}` / `trending_merge_peer_up{peer}` — запросы merge к пирам и их доступность
- `trending_merge_partial_results_total` — глобальные ответы с `partial: true`
- `trending_merge_duration_seconds` — длительность сетевого merge top-K (включая локальный вклад)
- `trending_api_rate_limited_requests_total` — запросы `/api/v1/*`, отклонённые rate limiter'ом (`429`)
- `trending_window_snapshot_duration_seconds` — длительность сохранения/восстановления снапшота окна
- `trending_window_snapshot_total{result}` — операции снапшота: `saved`, `empty`, `restored`, `error` (ошибки не
  роняют сервис — fail-open)
- `trending_window_snapshot_restored_queries` — число query, восстановленных из снапшота при старте
- `trending_window_snapshot_last_success_timestamp_seconds` — время последнего успешного снапшота (Unix)
- `trending_window_snapshot_size_bytes` — размер последнего снапшота в байтах

### Resource-метрики

- `trending_storage_window_seconds` — настроенный размер окна в секундах
- `trending_storage_buckets` — число бакетов окна
- `trending_storage_max_unique_queries` — лимит уникальных query
- `trending_storage_unique_queries` — уникальных запросов в окне (насыщение лимита)
- `trending_storage_total_events` — суммарное количество событий в окне
- `trending_dedup_cache_size` — текущий размер локального LRU событий (`event_id`; в Redis-режиме не ведётся)
- `trending_antibot_cache_size` — размер LRU-кэша анти-бота
- `trending_stoplist_size` — размер стоп-листа

**Плюс автоматически:** Go runtime метрики (goroutines, memory, GC) через `promhttp`.

### Полезные PromQL-запросы

```promql
# RPS обработки по статусам
sum by (status) (rate(trending_events_processed_total[1m]))

# p99 латентности API за 5 минут
histogram_quantile(0.99, sum by (le) (rate(trending_api_request_duration_seconds_bucket[5m])))

# Доля попаданий дедупликации
rate(trending_dedup_cache_hits_total[5m]) /
  (rate(trending_dedup_cache_hits_total[5m]) + rate(trending_dedup_cache_misses_total[5m]))

# Текущая конкурентность HTTP
trending_api_in_flight_requests

# Насыщение окна уникальными запросами (0..1)
trending_storage_unique_queries / trending_storage_max_unique_queries

# Поток poison-сообщений в DLQ и ошибки публикации
sum by (reason) (rate(trending_dlq_messages_total[1m]))
increase(trending_dlq_publish_errors_total[5m])

# Точный lag по партициям/суммарно и заполнение очереди
trending_kafka_partition_lag_messages
trending_kafka_consumer_lag_messages
trending_kafka_partition_lag_errors_total
trending_kafka_consumer_queue_length / clamp_min(trending_kafka_consumer_queue_capacity, 1)

# Сетевой merge top-K: запросы к пирам, частичные ответы и p95 длительности
sum by (peer, status) (rate(trending_merge_requests_total[1m]))
increase(trending_merge_partial_results_total[5m])
histogram_quantile(0.95, sum by (le) (rate(trending_merge_duration_seconds_bucket[5m])))

# Rate limiting API и свежесть снапшотов окна
sum(rate(trending_api_rate_limited_requests_total[1m]))
time() - trending_window_snapshot_last_success_timestamp_seconds
histogram_quantile(0.95, sum by (le) (rate(trending_window_snapshot_duration_seconds_bucket[5m])))
```

### Готовый Grafana-дашборд

Docker-compose автоматически поднимает Grafana с provisioned дашбордом **«Trending TopK Service»**, содержащим 13 ключевых
панелей:

- Events Processing Rate по статусам
- API Request Duration (p95, p99)
- Storage Metrics (unique queries, total events)
- Cache Rebuild Duration (p99)
- Kafka Message Lag (p95)
- Anti-Bot Cache Size & Stop List Size
- DLQ & Dedup Errors (per second)
- Kafka Consumer Lag & Queue
- Dedup Cache Hits / Misses (per second)
- Kafka Consumer Activity (fetches/messages/errors/rebalances)
- Global Merge Requests (per second): запросы к пирам, partial-ответы, peer up
- Global Merge Duration (p95, p99)

Скриншот дашборда — в [начале README](#trending-topk).

### Структурированные логи, трассировка и pprof

- **Логи:** `slog` JSON в stdout (`LOG_LEVEL`), поля access-лога: `request_id`, `method`, `path`, `route`, `status`,
  `duration_ms`, `bytes`; ошибки consumer/storage и recovery паники (со стеком) — структурированными записями.
  `X-Request-ID` принимается от клиента (если валиден) или генерируется и возвращается в ответе и в JSON ошибки.
- **OpenTelemetry (опционально):** при заданном `OTEL_EXPORTER_OTLP_ENDPOINT` HTTP-сервер оборачивается в
  `otelhttp`, трейсы экспортируются по OTLP/HTTP (`/v1/traces`, базовый endpoint дополняется автоматически) с
  `ParentBased(TraceIDRatioBased(ratio))`; при graceful shutdown батчи досылаются. Пустой endpoint — полный no-op
  (глобальный провайдер не меняется). Проброшенный `traceparent` работает и без экспорта.
- **pprof:** `/debug/pprof/*` только при `ENABLE_PPROF=true`, под write-токеном при заданном `API_TOKEN`;
  включены mutex/block профили. Профилирование под нагрузкой и выводы — в разделе «Производительность».

### Алерты Prometheus

Правила лежат в `monitoring/alerts.yml` и подключаются через `rule_files` в `monitoring/prometheus.yml`
(в Docker Compose файл монтируется в `/etc/prometheus/alerts.yml`). Список и статусы видны в Prometheus UI:
http://localhost:9090/alerts.

| Алерт | Условие | Severity |
|-------|---------|----------|
| `TrendingServiceDown` | `up{job="trending-service"} == 0` 1 минуту | critical |
| `TrendingAPILatencyHigh` | p99 HTTP API > 50ms 5 минут | warning |
| `TrendingAPIErrorRateHigh` | доля 5xx ответов API > 5% 5 минут | critical |
| `TrendingCacheRebuildSlow` | p99 пересборки кэша > 100ms 5 минут | warning |
| `TrendingKafkaLagHigh` | p95 lag событий Kafka > 10s 5 минут | warning |
| `TrendingAntiBotBlockRatioHigh` | анти-бот блокирует > 50% событий 10 минут | warning |
| `TrendingDLQPublishFailed` | ошибки публикации poison-сообщения в DLQ | critical |
| `TrendingDLQPoisonRateHigh` | доля poison-сообщений в DLQ > 5% 10 минут | warning |
| `TrendingDedupErrors` | ошибки Redis-дедупликации (fail-open) | warning |
| `TrendingKafkaConsumerLagHigh` | суммарный точный lag группы (fallback — оценка Reader.Stats().Lag) > 10000 сообщений 5 минут | warning |
| `TrendingKafkaPartitionLagHigh` | точный lag партиции > 5000 сообщений 5 минут | warning |
| `TrendingKafkaLagSourceErrors` | ошибки запросов точного lag из Kafka 10 минут | warning |
| `TrendingKafkaQueueSaturated` | очередь reader'а заполнена > 80% 5 минут | warning |
| `TrendingMergePeerDown` | `trending_merge_peer_up == 0` у пира 2 минуты | warning |
| `TrendingMergePartialResults` | ответы с `partial: true` за 5 минут | warning |

Alertmanager поднимается в `docker-compose.yml` сервисом `alertmanager` (`http://localhost:9093`, конфиг
`monitoring/alertmanager.yml`, volume `alertmanager_data`); `monitoring/prometheus.yml` направляет алерты в
`alertmanager:9093`. По умолчанию receiver — `null` (no-op): алерты видны в Prometheus/Alertmanager, но уведомления
не отправляются. Для Telegram/Slack раскомментируйте маршруты и receiver'ы в `monitoring/alertmanager.yml` и задайте
секреты; в production добавьте TLS/аутентификацию и HA Alertmanager (кластеризация/persistent volume). Подробности
и команды — в [deploy/README.md](deploy/README.md).

Валидация правил и конфигов:

```bash
docker run --rm --entrypoint /bin/promtool \
  -v "$PWD/monitoring:/etc/prometheus:ro" \
  prom/prometheus:v3.13.2@sha256:508729e0e2d18e11fd742a5a5ca70e557b940a93948c3c95fd0123a6fd538b69 \
  check config /etc/prometheus/prometheus.yml
docker run --rm --entrypoint /bin/amtool \
  -v "$PWD/monitoring/alertmanager.yml:/etc/alertmanager/alertmanager.yml:ro" \
  prom/alertmanager@sha256:4e3d029e69c7f61dd53a2b31a3dc427a2b81736cffca185c0854075e07969e36 \
  check-config /etc/alertmanager/alertmanager.yml
```

---

## 📈 Масштабирование

Сервис остаётся in-memory агрегатором: состояние окна конкретной реплики локально. Ниже — что уже реализовано
для масштабирования (in-process шарды, Redis-состояние, горизонтальный кластер с Kafka-партициями и сетевым merge),
и честные границы этой схемы.

### In-process шардирование по `hash(query)` (реализовано)

`STORAGE_SHARDS=N` (1..64; по умолчанию `1`, в Docker Compose `4`) включает `ShardedStorage`:

1. Каждое событие маршрутизируется в шард по FNV-1a 64 от `query`: все события одного запроса попадают в один
   `RingBufferStorage` (собственное окно, агрегатор, TTL-кэш и single-flight пересборка).
2. `GetTopEntries(limit)` берёт локальные top-K всех шардов, суммирует счётчики одинаковых query (на случай
   неконсистентного роутинга) и сортирует по `count desc, query asc`. Глобальный top-K лежит в объединении
   локальных top-K, поэтому merge корректен.
3. Стоп-лист и анти-бот — общие зависимости (`StopListStore`, `AntiBotLimiter`), одни на все шарды процесса.
4. Лимит `STORAGE_MAX_UNIQUE_QUERIES` действует на шард; совокупная ёмкость — `STORAGE_SHARDS × лимит`.
   `trending_storage_max_unique_queries` отражает произведение, а `unique_queries`/`total_events` — сумму
   атомарных счётчиков шардов на момент последнего `Add`.
5. Запись распределяется по нескольким мьютексам шардов вместо одного: это снимает contention между разными
   `query` внутри процесса, но не заменяет распределённый кластер. `GetTopEntries` также обновляет агрегированные
   gauge'и после чтения, чтобы вытеснение устаревших бакетов при пересборке кэша отражалось без нового `Add`.

### Разделяемые stoplist и anti-bot через Redis (реализовано)

При заданном `REDIS_URL` (`redis://` или `rediss://`) сервис на старте проверяет Redis (`PING`, таймаут 3s,
fail-fast), а затем использует:

- **Стоп-лист** — Redis SET `<REDIS_KEY_PREFIX>:stoplist:words`:
  - `Add`/`Remove` синхронно выполняют `SADD`/`SREM`; ошибка Redis возвращается из API как `500`
    (`Не удалось обновить стоп-лист`), успешная запись сразу обновляет локальный снапшот реплики.
  - `IsBlocked` использует локальный снапшот и обновляет его из Redis не чаще `REDIS_STOPLIST_SYNC_INTERVAL`
    (по умолчанию `1s`). Изменение с другой реплики становится видно фильтрации в пределах этого интервала
    (eventual consistency).
  - `GetAll` (`GET /api/v1/stoplist/`) всегда делает свежий `SMEMBERS`; при ошибке возвращает последний снапшот.
    Результат `SMEMBERS`/`refresh` применяется только если версия локального снапшота не менялась во время
    запроса (при конфликте `GetAll` повторяет чтение), поэтому устаревшее чтение не затирает read-your-writes.
  - Пустые элементы (`""`) из Redis игнорируются и в снапшоте, и в ответе `GetAll`.
- **Анти-бот** — Redis hash `<REDIS_KEY_PREFIX>:antibot:<sha256(user_id + "\0" + query)>` с полями `tokens`/`ts`
  и TTL `ANTIBOT_TTL`. Пополнение и списание токенов выполняет атомарный Lua-скрипт (`EVALSHA`/`EVAL`), поэтому
  лимит `ANTIBOT_MAX_TOKENS` общий для всех реплик и не превышается при конкурентных запросах. Время для
  пополнения берётся из `TIME` сервера Redis, а не из часов клиента, поэтому расхождение часов реплик не влияет
  на общий лимит. События без `user_id` не лимитируются и ключей не создают. `trending_antibot_cache_size` в
  Redis-режиме не обновляется (ключи истекают по TTL).

Без `REDIS_URL` (`go run ./cmd/server` по умолчанию) стоп-лист и анти-бот локальные: `StopList` с атомарной
JSON-персистентностью в `STORAGE_STOPLIST_FILE` и `AntiBot` на Token Bucket + LRU. В этом режиме они всё равно
общие для всех in-process шардов.

**Модель согласованности:**

| Операция | Гарантия | Поведение при ошибке/задержке |
|----------|----------|-------------------------------|
| `Add`/`Remove` стоп-листа | синхронная запись в Redis; локальный снапшот обновляется сразу (read-your-writes на этой реплике) | ошибка Redis → `500`, снапшот не меняется |
| `IsBlocked` на реплике | eventual: изменение с другой реплики видно в пределах `REDIS_STOPLIST_SYNC_INTERVAL`; устаревший `SMEMBERS` не затирает локальные записи (проверка версии) | Redis недоступен → fail-open по последнему снапшоту, повтор раз в интервал |
| `GetAll` стоп-листа | свежий `SMEMBERS` | ошибка Redis → последний снапшот (fail-open для чтения) |
| `Allow` анти-бота | атомарный Lua на каждый запрос; общий лимит пары `(user_id, query)` между репликами, время — `TIME` сервера Redis | Redis недоступен → fail-open (запрос пропускается) с warn-логом |
| Окно top-K | локально на каждой реплике по её партициям; глобальный top — сетевой merge `/internal/top`; при включённых снапшотах периодический per-replica дамп в Redis и восстановление своего ключа на старте | события между снапшотами/при ребалансе теряются; ошибки Redis fail-open; при недоступном пире — `partial: true` |

Совместимость с прежним поведением: локальный режим не требует Redis, а compose-стек по умолчанию использует
Redis с `appendonly yes` и volume `redis_data`.

### Что уже помогает

- **Чтение** масштабируется по ядрам: `GetTop`/`GetTopEntries` идут через `RWMutex` и TTL-кэш (single-flight
  пересборка), а при `STORAGE_SHARDS>1` дополнительно параллелит локальные чтения шардов.
- **Запись** ограничена мьютексом шарда; при нескольких шардах разные `query` пишутся в разные мьютексы.
  По бенчмаркам одного шарда — ~1.5M ops/s на 8 ядрах (с большим запасом для одного Kafka consumer'а).
- **Горизонтальное масштабирование** — несколько реплик в одном `KAFKA_GROUP_ID` делят партиции Kafka по
  `hash(query)`, а API собирает глобальный top через `/internal/top`; in-process шарды продолжают работать внутри
  каждой реплики.
- **Вертикальное масштабирование** — самый простой путь: больше CPU/RAM на инстанс, окно хранит только счётчики
  (`map[string]int`), а не сами события.
- **CPU/память** не растут от RPS: фиксированные бакеты ограничивают память окна; LRU-кэши анти-бота и
  дедупликации ограничены через env, а в Redis-режиме ключи анти-бота истекают по TTL.

### Горизонтальное масштабирование по Kafka-партициям (реализовано)

```mermaid
flowchart LR
    P[Producer / loadgen<br/>Key=query, kafka.Hash] --> K[(Kafka search_events<br/>4 partitions)]
    K --> A["app-a (group trending_service)<br/>partitions 0,1<br/>ShardedStorage"]
    K --> B["app-b (group trending_service)<br/>partitions 2,3<br/>ShardedStorage"]
    R[GET /api/v1/trending] --> A
    A -->|GET /internal/top + Bearer| B
    B -->|GET /internal/top + Bearer| A
    A --> M["Merger: sum count,<br/>sort count desc/query asc,<br/>limit; partial on error"]
```

1. **Kafka-партиционирование по `hash(query)`.** Продюсеры (`cmd/producer`, `cmd/loadgen`, интеграционные тесты)
   шлют сообщения с `Key = query` и `Balancer = &kafka.Hash{}`. `docker-compose.yml` создаёт `search_events` и
   `search_events_dlq` с `KAFKA_PARTITIONS` (по умолчанию `4`) партициями. Все события одного запроса стабильно
   попадают в одну партицию.
2. **Consumer group.** Все реплики используют один `KAFKA_GROUP_ID` и штатный `kafka.Reader` с `GroupID`: kafka-go
   распределяет партиции между живыми репликами, а при ребалансе перераспределяет их. Каждая реплика считает
   локальный top-K по своим партициям в `ShardedStorage`.
3. **Внутренний endpoint.** `GET /internal/top?limit=N` отдаёт локальный top реплики с абсолютными `count`
   (по умолчанию `N=100`, максимум `10000`), не опрашивая пиров. Вынесен на отдельный internal-listener
   (`INTERNAL_PORT`, по умолчанию `8081`, в compose не публикуется наружу для публичного API, только отдельные
   порты в кластерном override); публичный порт на `/internal/top` отвечает `404`. При заданном `INTERNAL_TOKEN`
   требует Bearer-токен; опционально TLS/mTLS (`INTERNAL_TLS_CERT_FILE`/`INTERNAL_TLS_KEY_FILE`/`INTERNAL_TLS_CA_FILE`).
4. **Сетевой merge.** При непустом `PEER_URLS` `internal/cluster.Merger` параллельно запрашивает `/internal/top?limit=N`
   у всех пиров с общим таймаутом `MERGE_TIMEOUT` (по умолчанию `2s`), суммирует `count` одинаковых `query`,
   сортирует по `count desc, query asc` и обрезает до `limit`. Корректность top-N следует из того, что глобальный
   top-N лежит в объединении локальных top-N. Если пир недоступен/ответил ошибкой или не уложился в таймаут,
   возвращается частичный результат (локальный + успешные пиры) и `"partial": true` в `/api/v1/trending`, растут
   `trending_merge_partial_results_total` и `trending_merge_peer_up{peer}=0`. Если `PEER_URLS` пуст, `Merger` не
   включается и single-node путь читает локальное хранилище напрямую.
5. **Запуск кластера.** `docker-compose.cluster.yml` поднимает `app-a` (public :18080, internal :18082) и `app-b`
   (public :18081, internal :18083) в одном consumer group и общем Redis, с `PEER_URLS` на internal-listener
   (`:8081` внутри compose-сети). `make cluster-up` / `make cluster-down`. Интеграционный тест
   `TestMultiReplicaMerge` проверяет disjoint-владение query, суммы и порядок глобального топа на обеих репликах,
   изоляцию публичного и internal портов; тест `TestReplicaStopDegradesGracefully` останавливает одну реплику во
   время Kafka-потока и проверяет `partial: true`, `peer_up=0`, рост partial/error-метрик и живость API
   survivor-реплики.
6. **Ограничения схемы.** Состояние окна при ребалансе не мигрирует: старые счётчики остаются у прежней реплики
   до истечения окна, новые пишет новая (сумма корректна, пока обе живы); при смерти реплики её окно теряется до
   накопления новых событий; при включённом снапшоте рестарт прогревает окно из своего ключа в Redis, но
   ownership при ребалансе не мигрирует. `PEER_URLS` статичен (нет service discovery), число партиций должно быть
   не меньше числа реплик, а каждый API-запрос делает fan-out на всех пиров (худший случай ограничен
   `MERGE_TIMEOUT`). Подробнее — в [ADR-0003](docs/adr/0003-horizontal-scaling.md) и
   [ADR-0004](docs/adr/0004-window-snapshot-warmup.md).

Для лимитов анти-бота на пользователя по всем запросам (а не только по паре `(user_id, query)`) текущая схема
ключа недостаточна — нужен отдельный ключ по `user_id` или партиция по `user_id`.

### Ограничения и эксплуатация

- **Kafka consumer group и ребаланс**: реплики делят партиции, но окно не мигрирует между ними. После смерти
  или рестарта реплики её партиции переходят живым, а накопленные счётчики теряются — спасение только через
  per-replica снапшот (`<prefix>:window:<replica_id>`) при рестарте той же реплики; новая владелица партиции
  снапшот умирающей не читает. Во время ребаланса старые счётчики ещё живут на прежней реплике, новые пишутся на
  новой, сумма корректна, пока обе доступны; при смерти реплики возвращает `partial: true`, а её партиции недосчитаны
  до нового прогрева. `TestReplicaStopDegradesGracefully` проверяет именно эту деградацию (API жив, `partial`,
  `peer_up=0`, рост partial/error-метрик). Для строгой непрерывности нужны transfer state и stateful ownership.
- **Сетевой merge**: `PEER_URLS` задаётся статически, без service discovery; неполный список пиров даёт неполный
  топ без `partial`. Каждый запрос `/api/v1/trending` делает fan-out (параллельно, с таймаутом `MERGE_TIMEOUT`);
  глобального кэша между репликами нет (только локальный TTL-кэш шардов). `/internal/top` доступен только на
  internal-listener (`INTERNAL_PORT`, по умолчанию `8081`; публичный порт → `404`), но без `INTERNAL_TOKEN` и
  TLS/mTLS он открыт любому, кто достучается до порта — прикрывайте сетью/NetworkPolicy и включайте токен/mTLS.
- **Холодный старт и снапшоты окна**: при `REDIS_URL` и `STORAGE_SNAPSHOT_INTERVAL > 0` реплика периодически
  сохраняет окно в Redis и на старте восстанавливает только свой ключ (`REPLICA_ID`); TTL `STORAGE_SNAPSHOT_TTL`
  ограничивает давность. Снапшот — снимок storage, а не атомарная пара с committed offset: при аварии события
  после последнего снапшота могут потеряться (offset уже закоммичен), а событие, попавшее в снапшот до commit,
  может посчитаться дважды после повторной доставки. Graceful shutdown останавливает consumer и сохраняет
  финальный снапшот, сокращая окно потерь, но не делая его транзакционным. Без Redis/при интервале `0` окно после
  рестарта пустое до накопления событий; для production нужны watermark offset'ов/stateful ownership и transfer
  состояния (см. [ADR-0004](docs/adr/0004-window-snapshot-warmup.md)).
- **Rate limiting и readiness**: token bucket (`API_RATE_LIMIT_RPS`) локальный для процесса, не распределён между
  репликами; ключ — Bearer-токен или IP из `RemoteAddr` (без доверенных прокси). `/ready` проверяет только
  доступность Redis (`PING` 2s) в Redis-режиме и не отражает lag/назначение партиций Kafka; в локальном режиме
  всегда `200`. `/health` — liveness без проверки зависимостей.
- **Graceful shutdown**: сервер перестаёт принимать HTTP-запросы и одновременно отменяет consumer, затем ждёт
  завершения (таймауты 5s/10s), сохраняет финальный снапшот окна (до 2s, если включён), закрывает Kafka reader и
  Redis-клиент.
- **Redis**: обязателен только при заданном `REDIS_URL`; недоступность Redis при старте — fail-fast, в работе
  стоп-лист/анти-бот/дедупликация/снапшоты окна деградируют fail-open (ошибки видны в метриках
  `*_errors_total`/`window_snapshot_total{result="error"}`). Для production нужны HA/AOF-мониторинг и контроль
  задержек Redis.
- **Стоп-лист в локальном режиме**: один JSON-файл = один writer; общий volume между репликами без координации
  не подходит — используйте Redis-режим или внешнее хранилище с версионированием.
- **Schema registry**: локальный (`schemas/search_event.v1.json` + `schemas/registry.json`), без внешнего
  Registry и автоматической проверки совместимости; продюсер валидирует строго, consumer сохраняет рантайм-
  нормализацию и DLQ.
- **Деплой**: liveness — `/health`, readiness — `/ready` (Redis); Helm-чарт задаёт probes, internal-listener,
  опциональные TLS/mTLS и peer URLs. Нет PDB/NetworkPolicy/HPA/Ingress, Alertmanager в compose с receiver `null`
  (без реальных уведомлений и HA). Rolling update пересоздаёт окно (частично спасает снапшот), поэтому для
  production нужны stateful ownership, контролируемый rolling update и HA Alertmanager/Redis. Это не
  production-ready HA-решение.

---

## 🧪 Тестирование

```bash
# Полная локальная проверка как в CI (fmt + lint + race-тесты + build)
make ci

# Только тесты с race detector и покрытием
make test-race

# Подробный вывод
go test ./... -v

# Бенчмарки storage и consumer (handleMessage с дедупликацией)
make bench
go test -run='^$' -bench=. -benchmem ./internal/storage/... ./internal/consumer/... -v

# Параллельные бенчмарки на разных CPU
go test -bench=Parallel -benchmem -cpu=1,2,4,8 ./internal/storage/... -v

# Короткий fuzz-прогон инвариантов окна и JSON-парсинга consumer'а (по 5с)
make test-fuzz
go test ./internal/storage -run='^$' -fuzz=FuzzRingBufferInvariants -fuzztime=5s
go test ./internal/consumer -run='^$' -fuzz=FuzzHandleMessageRaw -fuzztime=5s
go test ./internal/consumer -run='^$' -fuzz=FuzzHandleMessageNormalized -fuzztime=5s

# Линтер
make lint
```

**256 unit-тестов + 3 fuzz-цели + 15 бенчмарков + 4 интеграционных теста (тег `integration`: pipeline,
мульти-реплика, chaos остановки реплики и прогрев окна из снапшота; требуют Docker-стек). Покрытие:**

| Пакет | Тесты | Покрытие |
|-------|------:|---------:|
| `internal/storage` | 89 | 90.4% |
| `internal/api` | 46 | 94.7% |
| `internal/cluster` | 9 | 97.7% |
| `internal/consumer` | 40 | 90.5% |
| `internal/config` | 6 | 98.1% |
| `internal/observability` | 8 | 93.9% |
| `cmd/server` | 24 | 76.2% |
| `cmd/producer` | 8 | 50.7% |
| `cmd/loadtest` | 5 | 70.0% |
| `cmd/loadgen` | 14 | 84.8% |
| `schemas` | 7 | 89.5% |

- `storage`: StopList (персистентность, конкурентная запись, битый файл, ошибки загрузки/записи с сохранением
  in-memory состояния), AntiBot (пустой `user_id`, конкурентное создание корзины), RingBuffer (граница окна, скачок
  timestamp, single-flight кэш, пустой результат, кастомный бакет, лимиты длины query и уникальных ключей,
  window-метрики), `ShardedStorage` (стабильный роутинг query по FNV-1a, merge top-K с суммированием и сортировкой,
  общие стоп-лист/анти-бот, агрегация gauge-метрик, совпадение с single-shard, конкурентные Add/GetTop),
  снапшоты окна (round-trip top/счётчиков, ключ с `REPLICA_ID` и санитизацией, TTL, ошибки Redis fail-open,
  Manager: периодический цикл, восстановление на старте, финальный снапшот при остановке), Redis-адаптеры на
  miniredis (CRUD стоп-листа, видимость между репликами в пределах sync-интервала, fallback при недоступном Redis,
  гонка SMEMBERS с локальной записью и повтор GetAll, фильтрация пустых элементов, Lua Token Bucket: общий лимит,
  refill, конкурентность, TTL, fail-open, расчёт времени по Redis `TIME`), property-тесты инвариантов окна (сумма
  бакетов = агрегатор = totalEvents, старые события не влияют на топ, граница окна не затирает свежие данные) и
  `FuzzRingBufferInvariants`
- `api`: trending (валидация `limit`, cap 100, сортировка, JSON-ошибки), `/health`, `/ready` (200 и 503/таймаут),
  `/openapi.yaml`, `/metrics`, stoplist CRUD (со слешем и без), сортировка слов, Bearer-авторизация, ротация
  write/read-токенов, read-only роль и fail-closed, лимит тела 4KB для POST/DELETE (`413`), `invalid_query`/JSON-
  ошибки, `X-Request-ID` (валидный/невалидный/сгенерированный), JSON access-логи, recoverer с JSON `500` и стеком,
  CORS (wildcard, точные origin, preflight, отключение), метрики middleware (исключение служебных путей,
  `unmatched`, in-flight gauge), pprof с авторизацией и без, ошибка `StopListStore` (Add/Remove) → JSON `500`,
  `/internal/top` (counts, limit, default/cap, Bearer-токен), глобальный провайдер и `partial` в `/api/v1/trending`,
  изоляция роутов (публичный `/internal/top` → 404, internal-listener только `/internal/top` и `/health`),
  token-bucket rate limit (ключ по Bearer/IP, burst/refill, 429 + `Retry-After` + метрика, очистка неактивных
  клиентов и лимит `MaxClients`, служебные пути не лимитируются)
- `cluster`: merge локального top и пиров (суммы, сортировка, обрезка limit, проброс limit), `partial` при
  HTTP-ошибке/таймауте/невалидном JSON/отрицательном count, отсутствие пиров/limit 0, фильтрация нулевых count,
  ошибки создания запроса, отмена/таймаут контекста вызывающего не помечает пира недоступным, метрики `merge_*`
  и peer up
- `consumer`: валидация и нормализация событий (пустой `query`, `timestamp ≤ 0`, клампинг будущего timestamp),
  дедупликация `event_id`, вытеснение LRU и метрики dedup, тестируемый цикл `Start` через fake reader,
  DLQ (payload без потерь, ошибка публикации → нет commit, retries), Redis-дедупликация между репликами/рестартом,
  TTL и fail-open, lag/queue метрики из `Reader.Stats()`; бенчмарки
  `HandleMessage` unique/duplicate; fuzz `FuzzHandleMessageRaw` (произвольные байты без паники, всё дошедшее до
  storage прошло валидацию) и `FuzzHandleMessageNormalized` (нормализация пустого query/timestamp, дедупликация,
  регрессия невалидного UTF-8 → U+FFFD)
- `config`: значения по умолчания, env-переопределения (включая `KAFKA_BROKERS=a:9092,b:9092`, `KAFKA_DLQ_TOPIC`,
  `CONSUMER_DEDUP_TTL`, токены, OTel, `STORAGE_SHARDS`, `REDIS_URL`, `REDIS_KEY_PREFIX`,
  `REDIS_STOPLIST_SYNC_INTERVAL`, `PEER_URLS`, `INTERNAL_TOKEN`, `MERGE_TIMEOUT`, `INTERNAL_PORT`, `INTERNAL_TLS_*`,
  `API_RATE_LIMIT_*`, `STORAGE_SNAPSHOT_*`, `REPLICA_ID`), fallback битых значений и семантическая валидация
  (брокеры, пустые/пробельные topic/group, `DLQTopic == Topic`, лимиты, DLQ topic, dedup TTL, шарды 1..64, peer URL,
  merge timeout, Redis URL/prefix/interval, OTLP endpoint, sample ratio, конфликт портов, TLS-пара, неотрицательный
  rate limit, интервал/TTL снапшота, пустой `REPLICA_ID`)
- `observability`: JSON-логгер и уровни, парсинг/нормализация OTLP endpoint, no-op без endpoint, реальный экспорт
  спанов в тестовый OTLP-сервер и shutdown
- `server`: graceful shutdown по сигналу, ошибка listener/`Serve`, ошибка валидации конфига до запуска ресурсов,
  ошибка setup tracing, неожиданная ошибка consumer, ошибка `Stop()`, полная обвязка (CORS, read/write-токены и
  ротация, pprof, request ID, трассировка, вызов cleanup хранилища), `buildStorage` в локальном шардированном и
  Redis-режиме (miniredis), ошибка `PING` Redis и ошибка инициализации хранилища до старта listener, конфигурация
  с `PEER_URLS`/`INTERNAL_TOKEN`/`MERGE_TIMEOUT`, internal-listener (TLS/mTLS конфиг и реальный mTLS-запрос, пул
  keep-alive клиента пиров), wiring P2 (internal-listener, rate limit, `/ready`, snapshot-manager и shutdown)
- `producer`: структура батчей/сценариев, ожидания 9 accepted / 6 blocked_antibot, уникальность `event_id`,
  ключ `query` у сообщений, батчевая запись одним вызовом и проброс ошибок, отклонение невалидного события схемой
  до записи в Kafka
- `loadgen`: валидация флагов и help, генерация valid/duplicate/poison с ключом `query` и hot-query, hash-balancer,
  ошибки writer'а, отмена контекста, формат summary
- `loadtest`: валидация флагов, перцентили, успешный/ошибочный сценарии, ограничение RPS
- `schemas`: встроенные схема и манифест registry, `LoadRegistry`, валидация корректного примера и граничных случаев
  (обязательные поля, длины, целочисленный `timestamp`, запрет лишних полей)
- CI (GitHub Actions): job `test` — `gofmt`, `go build`, `go vet`, `golangci-lint` v2.16.0,
  `go test -race -cover ./...` и `make test-fuzz` (3 fuzz-цели по 5s) на каждый push/PR; job `integration` —
  `docker compose config`, сборка образа `app`, `promtool check rules`, `promtool check config` и
  `amtool check-config`, стек Kafka + Redis + app, проверка `/ready`, internal-listener (`:8081/internal/top`) и
  `404` публичного `/internal/top`, интеграционный тест Kafka → consumer → API (включая poison → DLQ),
  smoke-проверка (9 accepted / 6 blocked_antibot), проверка ключей анти-бота и dedup в Redis, короткий loadgen (5s),
  короткий loadtest (3s, 20 воркеров, max error rate 0.01) и `TestWindowSnapshotWarmup` (снапшот в Redis → рестарт
  контейнера → `restored_queries > 0` и query в топе); job `cluster` — `docker compose -f docker-compose.yml -f
  docker-compose.cluster.yml config`, Kafka (4 партиции) + Redis + app-a/app-b, ожидание health обоих,
  `TestMultiReplicaMerge` с `CLUSTER_REPLICA_URLS`, `CLUSTER_INTERNAL_URLS` и `INTERNAL_TOKEN` (disjoint локальные
  топы, глобальный merge и порядок на обеих репликах, изоляция публичного `/internal/top`) и
  `TestReplicaStopDegradesGracefully` (остановка app-a через `docker stop`, `partial=true`, `peer_up=0`, рост
  partial/error-метрик, survivor `/health` и `/ready` остаются `200`)

### Нагрузочный тест

В репозитории есть zero-dependency генератор `cmd/loadtest` (аналог минимального vegeta/k6) и Makefile-цель:

```bash
# против локального или Docker-стека
make loadtest LOADTEST_DURATION=10s LOADTEST_CONCURRENCY=50

# с ограничением RPS и своим URL
go run ./cmd/loadtest \
  -url "http://localhost:8080/api/v1/trending?limit=10" \
  -duration 30s -concurrency 50 -rate 1000 -max-error-rate 0.01
```

Он печатает RPS, error rate, распределение статусов и p50/p95/p99/max латентности; при превышении
`-max-error-rate` завершается с ненулевым кодом. Для полноценного soak/стресс-теста с Kafka-потоком и pprof
генератор можно запускать против Docker-стека.

### E2E-проверка и smoke

```bash
# 1. Поднять стек
docker compose up -d --build

# 2. Интеграционный тест Kafka -> consumer -> storage -> API (build-тег integration)
make test-integration
# внутри: 5 событий + дубль event_id + poison в Kafka, ожидание query в /api/v1/trending,
# рост dedup duplicate, DLQ invalid_json и чтение DLQ-записи с исходным payload

# 3. Smoke демо-продюсера и метрик (ожидает +9 accepted, +6 blocked_antibot и 200 от API)
make smoke

# 4. Мульти-реплика: две реплики, hash(query)-партиции и сетевой merge
make cluster-up
CLUSTER_REPLICA_URLS=http://localhost:18080,http://localhost:18081 KAFKA_BROKERS=localhost:9092 \
  go test -tags=integration -count=1 -run TestMultiReplicaMerge ./internal/integration
# Chaos: остановка app-a при живом app-b (survivor должен вернуть partial=true, peer_up=0)
CHAOS_SURVIVOR_URL=http://localhost:18081 CHAOS_STOP_CONTAINER="$(docker compose -f docker-compose.yml -f docker-compose.cluster.yml ps -q app-a)" \
  KAFKA_BROKERS=localhost:9092 go test -tags=integration -count=1 -run TestReplicaStopDegradesGracefully ./internal/integration
make cluster-down

# 4b. Прогрев окна: периодический снапшот в Redis -> graceful restart -> восстановление
SNAPSHOT_URL=http://localhost:8080 SNAPSHOT_CONTAINER=trending_topk_app KAFKA_BROKERS=localhost:9092 \
  go test -tags=integration -count=1 -run TestWindowSnapshotWarmup ./internal/integration

# 5. Общее состояние в Redis, короткий loadgen (Kafka) и loadtest (HTTP)
docker compose exec -T redis redis-cli --scan --pattern 'trending-topk:antibot:*' | head
docker compose exec -T redis redis-cli --scan --pattern 'trending-topk:dedup:*' | head
go run ./cmd/loadgen -brokers localhost:9092 -topic search_events -duration 10s -rate 500 -poison-rate 0.05
go run ./cmd/loadtest -url "http://localhost:8080/api/v1/trending?limit=10" -duration 3s -concurrency 20

# 6. Ручные проверки API/pprof/OpenAPI/CORS
curl -s "http://localhost:8080/api/v1/trending?limit=5"
curl -s http://localhost:8080/openapi.yaml | head
curl -s http://localhost:8080/metrics | grep -E 'trending_(events_processed|dedup|storage|antibot)'
curl -s -i "http://localhost:8080/api/v1/trending?limit=1" -H 'Origin: http://localhost:3000' | grep -i x-request-id

# Стоп-лист, авторизация и персистентность
curl -s -X POST http://localhost:8080/api/v1/stoplist/ \
  -H "Content-Type: application/json" -d '{"word":"spam"}'
docker compose exec -T redis redis-cli SMEMBERS trending-topk:stoplist:words
docker compose restart app
curl -s http://localhost:8080/api/v1/stoplist/

# Prometheus target и правила
curl -s http://localhost:9090/api/v1/rules | head
```

Ожидаемо: топ непустой, после демо-продюсера `accepted` вырос на 9, `blocked_antibot` — на 6, дубль `event_id`
учтён в `duplicate` и `dedup_cache_hits_total`; poison-сообщения попали в `search_events_dlq` и метрику
`trending_dlq_messages_total`; в Redis появились ключи `trending-topk:antibot:*`, `trending-topk:dedup:*` и
`trending-topk:stoplist:words`; loadgen и loadtest завершились без ошибок; Prometheus target `app:8080` — `up`,
правила алертов загружены, дашборд Grafana заполнен, `spam` остаётся в стоп-листе после рестарта (Redis). Скрипт `scripts/smoke.sh`
завершается кодом `1` с диагностикой в stderr, если прирост метрик или ответ API не совпал с ожиданием.

---

## 🧭 Ограничения и развитие

Сервис — учебно-практический MVP с сознательно очерченной границей возможностей. Реализованы: P0 (commit-safe
дедупликация `event_id`, точный per-partition lag), P1 (per-replica снапшоты окна с прогревом на старте,
усиленный loadgen с hot-query, chaos-тест рестарта реплики) и P2 (отдельный internal-listener с TLS/mTLS, `/ready`,
rate limiting, локальный schema registry, Alertmanager с `null` receiver, Helm-чарт). Это **не production-ready HA
кластер**: ниже перечислены ограничения, которые сохраняются намеренно.

| Ограничение | Следствие | Что делать в production |
|-------------|-----------|--------------------------|
| Горячее окно top-K только в памяти реплики; в Redis сохраняется периодический per-replica снапшот (`STORAGE_SNAPSHOT_INTERVAL`, TTL `STORAGE_SNAPSHOT_TTL`) | при рестарте реплика восстанавливает только свой ключ `<prefix>:window:<replica_id>`; снапшот не атомарен с committed offset: события после последнего снапшота могут потеряться, а попавшее в снапшот до commit событие — посчитаться дважды при повторной доставке; при ребалансе ownership состояние не мигрирует, новая реплика считает свою партицию с нуля/из старого снапшота | stateful ownership, snapshot/transfer состояния при ребалансе, watermark committed offset на партицию, versioned schema снапшота |
| Горизонтальный масштаб: Kafka-партиции `hash(query)` + consumer group + сетевой merge `/internal/top` | реплики делят партиции и собирают глобальный top; при смерти/таймауте пира возвращается `partial: true`, его окно теряется; `PEER_URLS` статичен, fan-out на каждый запрос, глобального кэша нет; неполный `PEER_URLS` даёт неполный топ без `partial` | service discovery/health-aware peers, глобальный кэш или отдельный aggregator, PDB и контролируемый rolling update |
| Internal-listener `INTERNAL_PORT` (по умолчанию `8081`) отделён от публичного порта: только `GET /internal/top` и `GET /health`; публичный `/internal/top` → `404` | TLS/mTLS опционален (`INTERNAL_TLS_*`), `INTERNAL_TOKEN` опционален; без них локальные счётчики query доступны любому, кто достучается до internal-порта; отмена/таймаут клиентского контекста не отмечает пира down | закрыть internal-порт на уровне сети/NetworkPolicy, обязательно `INTERNAL_TOKEN` и mTLS, отдельный ingress/port |
| `/ready` проверяет только доступность Redis (`PING` 2s) в Redis-режиме | не проверяет lag, назначение партиций Kafka и готовность consumer'а; локальный режим всегда `200`; graceful shutdown не дренирует in-flight fan-out | readiness с проверкой consumer assignment/lag, lifecycle preStop и PDB |
| Rate limiting (`API_RATE_LIMIT_RPS > 0`) — in-memory token bucket на процесс | ключ — Bearer-токен или IP (без разбора прокси-заголовков); лимиты не разделяются между репликами, суммарный лимит = `RPS × реплики`; `429` содержит `Retry-After` в целых секундах; при переполнении `API_RATE_LIMIT_MAX_CLIENTS` вытесняются только неактивные >10 мин, иначе новый клиент отклоняется | распределённый limiter (Redis/Envoy), учёт доверенных прокси, per-token квоты |
| Дедупликация `event_id`: LRU в памяти или Redis SET NX EX с TTL `CONSUMER_DEDUP_TTL`; маркер ставится до commit offset | в Redis-режиме общая между репликами и переживает рестарт в пределах TTL; при недоступном Redis — fail-open (возможны дубли), ошибка `Remember` инкрементирует `trending_dedup_errors_total`; без Redis рестарт/вытеснение LRU теряет память | Redis HA, идемпотентное хранилище/транзакционный commit, compacted topic или окно по времени |
| Точный lag считается на `kafka.Client` для назначенных партиций | при ошибке метрик используется fallback `Reader.Stats().Lag()`; при отсутствии назначенных партиций lag не определён | мониторинг consumer group lag на стороне Kafka/экспортёра и алерты на лаг/ошибки |
| Стоп-лист: локальный JSON-файл (1 writer) или Redis SET | локальный файл не годится для нескольких реплик; Redis-фильтрация eventual в пределах `REDIS_STOPLIST_SYNC_INTERVAL`, ошибки записи → `500` | версионируемый стоп-лист (БД/etcd + watch) и/или синхронная проверка на запросе |
| Анти-бот: локальный LRU или Redis Lua по паре `(user_id, query)` | в Redis-режиме fail-open при недоступном Redis; лимиты по пользователю на все запросы не общие; `trending_antibot_cache_size` не ведётся | Redis HA с мониторингом, отдельный ключ/лимит по `user_id`, fail-closed там, где важнее защита |
| Redis — опциональная внешняя зависимость | при `REDIS_URL` старт падает, если Redis недоступен (`PING` 3s); в работе возможна деградация fail-open (снапшоты окна, дедупликация, стоп-лист/анти-бот) | HA Redis (Sentinel/Cluster), AOF/репликация, алерты на доступность и латентность |
| `STORAGE_MAX_UNIQUE_QUERIES` действует на шард и реплику | суммарная ёмкость кластера = `реплики × STORAGE_SHARDS × лимит`; на одну партицию приходится свой лимит | единый лимит на уровне кластера/координатора |
| Schema registry локальный: `schemas/search_event.v1.json` + `schemas/registry.json` (subject `search_events-value`, версия 1, `BACKWARD`) | нет внешнего Confluent Schema Registry и автоматической проверки совместимости; валидатор продюсера строгий (целочисленный `timestamp`, Unicode-длины), consumer сохраняет рантайм-нормализацию и DLQ | подключить CI-проверку совместимости/внешний registry, контрактные тесты продюсеров |
| DLQ хранит исходный payload в base64 (+33%) | compose ограничивает исходный топик 1MB, DLQ — 4MB, поэтому poison до 1MB помещается; сообщения >1MB от внешних продюсеров отклоняются source-топиком | лимит на размер сообщения в контракте, ссылка на объектное хранилище (hash/URI) для больших payload |
| Bearer-токены стоп-листа (write/read + ротация `*_PREVIOUS`) | нет полноценных ролей, per-user токенов и аудита | OAuth2/mTLS + RBAC, per-token scopes и аудит-лог |
| Alertmanager в Docker Compose с receiver `null` | алерты видны в Prometheus/Alertmanager, но уведомления не отправляются; нет HA-кластера Alertmanager, TLS/auth и persistent volume в production | настроить Telegram/Slack/PagerDuty (примеры в `monitoring/alertmanager.yml`), HA Alertmanager и секреты |
| Helm-чарт: Deployment, Service (8080/8081), ConfigMap, Secret, startup/readiness/liveness probes, optional internal TLS/mTLS | не содержит HPA/PDB/NetworkPolicy/Ingress, не управляет внешними секретами; rolling update пересоздаёт окно (спасает только снапшот) | PDB, NetworkPolicy, внешний secret manager, Ingress с mTLS, Argo Rollouts/stateful набор |
| `cmd/loadgen` даёт Kafka-поток (дубли/poison/hot-query), `cmd/loadtest` — HTTP API | длительного soak на часы нет; замеры P1/P2 сделаны на 8 CPU/16 ГБ в Docker и не являются SLA; access-лог синхронный (`LOG_LEVEL=warn` предпочтителен) | длительный soak с SLO-бюджетами, асинхронный логгер, отдельный стенд для нагрузочных сравнений |
| Нет полноценного HA и zero-downtime обновлений | реплик может быть несколько и API доступен при смерти пира (`partial: true`), но окно умершей реплики теряется до восстановления из снапшота, а rolling update теряет события между снапшотами | stateful ownership, миграция состояния при ребалансе, PDB, контролируемый rolling update |

**Лицензия:** [MIT](LICENSE). Архитектурные решения и модель согласованности описаны в
[ADR-0001](docs/adr/0001-architecture-and-consistency.md),
[ADR-0002](docs/adr/0002-write-path-reliability.md),
[ADR-0003](docs/adr/0003-horizontal-scaling.md),
[ADR-0004](docs/adr/0004-window-snapshot-warmup.md) и
[ADR-0005](docs/adr/0005-operational-readiness.md).

**Куда развивать:** миграция/передача состояния окна при ребалансе, service discovery и health-aware маршрутизация
пиров, распределённый rate limiter, Redis HA, внешний schema registry с автоматической проверкой совместимости,
HA Alertmanager и длительные soak-прогоны с Kafka-потоком. Уже реализованы: JSON-логи, request ID, опциональный
OpenTelemetry, pprof, OpenAPI 3.1, in-process шардирование, Redis-адаптеры стоп-листа/анти-бота/дедупликации,
DLQ, Kafka-партиционирование по `hash(query)`, горизонтальный merge top-K, per-replica снапшоты окна, отдельный
internal-listener с TLS/mTLS, `/ready`, token-bucket rate limiting, schema registry, Alertmanager, Helm-чарт,
property/fuzz-тесты, chaos-тест и расширенный CI.
