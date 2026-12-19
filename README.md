# Trending TopK

[![CI](https://github.com/GuruProger/trending-topk/actions/workflows/ci.yml/badge.svg)](https://github.com/GuruProger/trending-topk/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)

**In-memory сервис топ-N поисковых запросов за последние 5 минут.** Читает поток из Kafka, агрегирует его в 300
односекундных бакетах, отдаёт топ из кэша за ~100 нс и защищается от накруток. Go 1.26, Kafka, Prometheus, Grafana —
весь стек поднимается одной командой `docker compose up -d --build`. Поддерживает горизонтальное масштабирование:
партиционирование Kafka по `hash(query)`, несколько реплик в одной consumer group и сетевой merge top-K через
`/internal/top`.

[![Grafana dashboard](docs/screenshots/grafana-dashboard.png)](docs/screenshots/grafana-dashboard.png)

<sub>Grafana после демо-прогона: rate событий по статусам, p95/p99 API, storage, anti-bot, Kafka lag и cache rebuild.</sub>

## 📋 Содержание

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
# app-a :18080, app-b :18081, Kafka с 4 партициями, общие Redis и consumer group
INTERNAL_TOKEN=dev-secret make cluster-up

# Любая реплика отдаёт глобальный top-K, опрашивая пира через /internal/top
curl "http://localhost:18080/api/v1/trending?limit=10"

# Остановить и удалить volume'ы кластерного стека
make cluster-down
```

Реплики входят в один `KAFKA_GROUP_ID`: партиции делятся между ними, сообщения продюсеров/loadgen ключуются `query`
(`kafka.Hash`), поэтому все события одного запроса попадают в одну партицию и на одну реплику. `/api/v1/trending`
суммирует локальный top и ответы пиров (`PEER_URLS`); при недоступном пире возвращается `partial: true`.
`/internal/top` защищён `INTERNAL_TOKEN`, если он задан. Подробности и ограничения — в разделе
[«Масштабирование»](#-масштабирование) и [ADR-0003](docs/adr/0003-horizontal-scaling.md).

### Остановка

```bash
docker compose down       # остановить стек, данные Prometheus/Grafana сохранить
docker compose down -v    # остановить и удалить volume'ы
```

### Доступные сервисы

| Сервис     | URL                          | Логин/Пароль      |
|------------|------------------------------|-------------------|
| API        | http://localhost:8080        | —                 |
| Health     | http://localhost:8080/health | —                 |
| OpenAPI    | http://localhost:8080/openapi.yaml | —           |
| Metrics    | http://localhost:8080/metrics| —                 |
| Redis      | `redis:6379` (внутри compose-сети) | —           |
| Prometheus | http://localhost:9090        | —                 |
| Алерты     | http://localhost:9090/alerts | —                 |
| Grafana    | http://localhost:3000        | `admin` / `admin` |

В кластерном override (`docker-compose.cluster.yml`) дополнительно поднимаются `app-a` на
http://localhost:18080 и `app-b` на http://localhost:18081.

Стоп-лист и анти-бот в Docker по умолчанию хранятся в Redis (volume `redis_data`, включён AOF). Локальный JSON-файл
стоп-листа (volume `stoplist_data`, `/data/stoplist.json`) используется только в локальном режиме без `REDIS_URL`.
Запись в стоп-лист (`POST`/`DELETE`) защищается Bearer-токеном `API_TOKEN`, чтение можно закрыть отдельным
read-only токеном `API_READ_TOKEN`. Токены поддерживают ротацию через `*_PREVIOUS`-переменные.

### Конфигурация (env)

| Переменная | По умолчанию | Назначение |
|------------|--------------|------------|
| `SERVER_PORT` | `8080` | Порт HTTP API (1..65535) |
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
| `STORAGE_SHARDS` | `1` (`4` в compose) | Число in-process шардов по `hash(query)` (1..64); 1 — один RingBuffer |
| `REDIS_URL` | пусто (`redis://redis:6379/0` в compose) | URL Redis для разделяемых стоп-листа и анти-бота (`redis://`/`rediss://`); пусто — локальный режим |
| `REDIS_KEY_PREFIX` | `trending-topk` | Префикс ключей Redis (`<prefix>:stoplist:words`, `<prefix>:antibot:<hash>`) |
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
заменяются значениями по умолчанию. Семантически несовместимая конфигурация, прошедшая разбор (порт вне `1..65535`,
брокер не `host:port`, бакет меньше секунды или не кратен ей, окно меньше бакета или не делится на бакет нацело,
`STORAGE_SHARDS > 64`, нецелевой `CONSUMER_DEDUP_TTL`, пустые/с пробелами по краям `KAFKA_TOPIC` и `KAFKA_GROUP_ID`,
`KAFKA_DLQ_TOPIC == KAFKA_TOPIC` (иначе poison зациклится сам в себя), пробелы в `KAFKA_DLQ_TOPIC`, некорректный
`PEER_URLS`, неположительный `MERGE_TIMEOUT`, некорректный `REDIS_URL` (схема не `redis`/`rediss` или нет host),
некорректный OTLP-endpoint), останавливает старт сервиса с понятной ошибкой. `KAFKA_BROKERS=a:9092,b:9092`
поддерживается — пробелы вокруг адресов обрезаются.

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
│   ├── server/main.go              # Точка входа, выбор local/Redis storage, Merger, OTel, graceful shutdown
│   ├── server/main_test.go         # Тесты shutdown, buildStorage (local/Redis), ошибок и полной обвязки
│   ├── producer/main.go            # Демо-продюсер (батчи, анти-бот 9 accepted / 6 blocked)
│   ├── loadtest/                   # Нагрузочный генератор HTTP API + тесты
│   └── loadgen/                    # Нагрузочный/soak-генератор Kafka-потока (дубли, poison) + тесты
├── internal/
│   ├── api/
│   │   ├── handler.go              # Роуты, Bearer auth write/read, internal token, опция GlobalTop
│   │   ├── trending.go             # GET /api/v1/trending (локальный или глобальный merge top-K)
│   │   ├── internal_top.go         # GET /internal/top?limit=N — локальный top реплики для пиров
│   │   ├── stoplist.go             # CRUD /api/v1/stoplist/ (лимит тела 4KB)
│   │   ├── openapi.go              # Встроенная OpenAPI-спека GET /openapi.yaml
│   │   ├── openapi.yaml            # Спецификация OpenAPI 3.1.0
│   │   ├── pprof.go                # Опциональный /debug/pprof/* под write-токеном
│   │   ├── middleware.go           # Request ID, JSON access-log, recoverer, CORS
│   │   ├── metrics_middleware.go   # Prometheus middleware + in-flight gauge
│   │   └── *_test.go               # HTTP, middleware и internal/top тесты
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
│   │   └── cluster_test.go         # E2E двух реплик: hash-партиции, disjoint top, merge (тег integration)
│   ├── observability/
│   │   ├── logger.go               # JSON slog-логгер по LOG_LEVEL
│   │   └── tracing.go              # Опциональный OTLP/HTTP экспорт трейсов
│   ├── metrics/metrics.go          # Определения 36 Prometheus-метрик
│   ├── models/event.go             # Контракт SearchEvent (включая event_id)
│   └── storage/
│       ├── storage.go              # Интерфейсы TrendingStorage/StopListStore/AntiBotLimiter, Options, Dependencies
│       ├── sharded.go              # ShardedStorage: роутинг hash(query) (FNV-1a) и merge top-K
│       ├── ring_buffer.go          # Sliding window + aggregator + лимиты + кэш top-K
│       ├── stoplist.go             # Локальный стоп-лист + атомарная JSON-персистентность
│       ├── antibot.go              # Локальный Token Bucket + LRU
│       ├── redis_stoplist.go       # Redis SET стоп-листа + снапшот и consistency-модель
│       ├── redis_antibot.go        # Redis Lua Token Bucket (общий лимит между репликами)
│       ├── ring_buffer_property_test.go # Property/fuzz-инварианты скользящего окна
│       ├── *_test.go               # Unit- и miniredis-тесты (включая sharded_test.go)
│       └── *_bench_test.go         # Бенчмарки
├── scripts/
│   └── smoke.sh                    # Smoke: демо-продюсер, accepted/blocked, /api/v1/trending
├── monitoring/
│   ├── prometheus.yml              # Конфиг Prometheus + rule_files
│   ├── alerts.yml                  # 15 алертов (down, latency, 5xx, cache, lag, anti-bot, DLQ, dedup, queue, merge)
│   └── grafana/provisioning/       # Auto-provisioned datasources & dashboards
├── docs/
│   ├── adr/0001-architecture-and-consistency.md # ADR по in-memory окну, шардам и Redis
│   ├── adr/0002-write-path-reliability.md       # ADR по DLQ, Redis-дедупликации и lag-метрикам
│   ├── adr/0003-horizontal-scaling.md           # ADR по Kafka-партициям, репликам и сетевому merge
│   └── screenshots/               # Скриншоты для README
├── LICENSE                         # MIT License
├── Dockerfile                      # Multi-stage сборка (образы закреплены по digest)
├── .dockerignore                   # Исключения для docker build context
├── docker-compose.yml              # Kafka KRaft + Redis + app + Prometheus + Grafana
├── docker-compose.cluster.yml      # Override: две реплики app-a/app-b с PEER_URLS друг на друга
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
| **Redis (опционально)**      | `REDIS_URL`: стоп-лист, анти-бот, дедупликация `event_id`; окно top-K остаётся in-memory на каждой реплике |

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
| `200` | JSON | успех |
| `400` | `Invalid limit parameter` | `limit` не число или `< 1` |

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

### `GET /internal/top?limit=N`

Внутренний эндпоинт для сетевого merge: возвращает **локальный** top реплики с абсолютными счётчиками и не
опрашивает других пиров (чтобы исключить рекурсию). Используется `Merger` других реплик.

- `limit` (optional) — по умолчанию `100`, максимум `10000`; нечисловое значение или `< 1` → `400`.
- Если задан `INTERNAL_TOKEN`, требуется заголовок `Authorization: Bearer <token>`, иначе `401` с
  `WWW-Authenticate: Bearer realm="trending-topk-internal"`. Без токена эндпоинт открыт (рекомендуется задавать
  токен и/или закрывать его на уровне сети/ingress).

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

### `GET /health`

Health-check для liveness/readiness probes.

**Пример запроса:**

```bash
curl http://localhost:8080/health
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

Замер против compose-стека (`cmd/loadtest`, 8 секунд, concurrency=100, `ENABLE_PPROF=true`, `LOG_LEVEL=info`):

| Метрика | Значение |
|---------|----------|
| Запросов / RPS | 147 690 / ~18 452 req/s |
| Ошибки | 0 (100% `200`) |
| Latency | p50 4.64ms, p95 11.24ms, p99 15.24ms, max 35.73ms |

Во время прогона снимался CPU-профиль 8 секунд:
`curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/debug/pprof/profile?seconds=8" -o cpu.pprof`.

**Что показал pprof:**

- **CPU:** ~27.8% сэмплов — `linux.Syscall6` (сетевые syscall'ы и запись ответов), ~32% cum у
  `RequestLogger`/`log/slog` (`main.run.RequestLogger.func7.1`). На горячем пути приложения заметны также
  `encoding/json` (сериализация ответа/декодирование) и аллокации `runtime.mallocgc`.
- **Mutex/block contention:** верхняя запись mutex-профиля — `sync.Mutex` внутри `log/slog.(*commonHandler).handle`
  из `RequestLogger`: синхронная JSON-запись access-лога на каждый запрос сериализует горутины под высоким RPS.
  Блокировки `storage`/`GetTop` в топ не попали — single-flight кэш и `RWMutex` работают как задумано.
  В block-профиле — штатные ожидания (`select` в TTL-LRU, Kafka consumer heartbeat/fetch).
- **Вывод:** приложение упирается не в агрегатор, а в сетевой I/O и синхронный access-лог. В `RequestLogger`
  добавлена проверка `logger.Enabled` до сборки атрибутов, а служебные пути логируются на `debug`. Для максимума
  throughput под нагрузкой используйте `LOG_LEVEL=warn` (access-логи отключаются без аллокаций) либо асинхронный
  логгер/сэмплирование; pprof-эндпоинты оставляйте включёнными только на время отладки.

> Цифры зависят от CPU/ресурсов контейнера и включённого профилирования; замеры выше — не SLA, а ориентир для
> сравнения изменений.

---

## 📊 Мониторинг

Сервис экспортирует **36 метрик Prometheus**, сгруппированных по назначению.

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

Alertmanager в MVP не поднимается — правила видны в Prometheus, но для уведомлений (Telegram/Slack/PagerDuty) нужно
добавить Alertmanager и настроить маршруты. Валидация правил:

```bash
docker run --rm --entrypoint /bin/promtool \
  -v "$PWD/monitoring/alerts.yml:/alerts.yml:ro" \
  prom/prometheus:v3.13.2@sha256:508729e0e2d18e11fd742a5a5ca70e557b940a93948c3c95fd0123a6fd538b69 \
  check rules /alerts.yml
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
| Окно top-K | локально на каждой реплике по её партициям; глобальный top — сетевой merge `/internal/top` | теряется при рестарте/смерти реплики; при недоступном пире — `partial: true`; в Redis не хранится |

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
   (по умолчанию `N=100`, максимум `10000`), не опрашивая пиров. При заданном `INTERNAL_TOKEN` требует Bearer-токен.
4. **Сетевой merge.** При непустом `PEER_URLS` `internal/cluster.Merger` параллельно запрашивает `/internal/top?limit=N`
   у всех пиров с общим таймаутом `MERGE_TIMEOUT` (по умолчанию `2s`), суммирует `count` одинаковых `query`,
   сортирует по `count desc, query asc` и обрезает до `limit`. Корректность top-N следует из того, что глобальный
   top-N лежит в объединении локальных top-N. Если пир недоступен/ответил ошибкой или не уложился в таймаут,
   возвращается частичный результат (локальный + успешные пиры) и `"partial": true` в `/api/v1/trending`, растут
   `trending_merge_partial_results_total` и `trending_merge_peer_up{peer}=0`. Если `PEER_URLS` пуст, `Merger` не
   включается и single-node путь читает локальное хранилище напрямую.
5. **Запуск кластера.** `docker-compose.cluster.yml` поднимает `app-a` (:18080) и `app-b` (:18081) в одном
   consumer group и общем Redis, с `PEER_URLS` друг на друга. `make cluster-up` / `make cluster-down`.
   Интеграционный тест `TestMultiReplicaMerge` проверяет disjoint-владение query, суммы и порядок глобального топа
   на обеих репликах, а также `401` на `/internal/top` без токена.
6. **Ограничения схемы.** Состояние окна при ребалансе не мигрирует: старые счётчики остаются у прежней реплики
   до истечения окна, новые пишет новая (сумма корректна, пока обе живы); при смерти реплики её окно теряется до
   накопления новых событий. `PEER_URLS` статичен (нет service discovery), число партиций должно быть не меньше
   числа реплик, а каждый API-запрос делает fan-out на всех пиров (худший случай ограничен `MERGE_TIMEOUT`).
   Подробнее — в [ADR-0003](docs/adr/0003-horizontal-scaling.md).

Для лимитов анти-бота на пользователя по всем запросам (а не только по паре `(user_id, query)`) текущая схема
ключа недостаточна — нужен отдельный ключ по `user_id` или партиция по `user_id`.

### Ограничения и эксплуатация

- **Kafka consumer group и ребаланс**: реплики делят партиции, но окно не мигрирует между ними. После смерти
  или рестарта реплики её партиции переходят живым, однако накопленные ею счётчики теряются — топ недосчитан по
  этим партициям до нового прогрева. Во время ребаланса старые счётчики ещё живут на прежней реплике, новые
  пишутся на новой, сумма корректна, пока обе реплики доступны; если прежняя реплика умерла — её окно пропадает.
  Нужны снапшоты/transfer state и stateful ownership для строгой непрерывности.
- **Сетевой merge**: `PEER_URLS` задаётся статически, без service discovery; неполный список пиров даёт неполный
  топ без `partial`. Каждый запрос `/api/v1/trending` делает fan-out (параллельно, с таймаутом `MERGE_TIMEOUT`);
  глобального кэша между репликами нет (только локальный TTL-кэш шардов). `/internal/top` живёт на том же порту,
  что и публичный API, и без `INTERNAL_TOKEN` открыт — прикрывайте его сетью/ingress.
- **Холодный старт**: после рестарта реплики (или перераспределения партиций) её окно пустое до накопления событий;
  для production нужен прогрев из аналитического хранилища или snapshot состояния. Redis хранит только
  стоп-лист/анти-бот/дедупликацию, не окно.
- **Graceful shutdown**: сервер перестаёт принимать HTTP-запросы и одновременно отменяет consumer, затем ждёт
  завершения (таймауты 5s/10s), закрывает Kafka reader и Redis-клиент.
- **Redis**: обязателен только при заданном `REDIS_URL`; недоступность Redis при старте — fail-fast, в работе
  стоп-лист/анти-бот деградируют fail-open. Для production нужны HA/AOF-мониторинг и контроль задержек Redis.
- **Стоп-лист в локальном режиме**: один JSON-файл = один writer; общий volume между репликами без координации
  не подходит — используйте Redis-режим или внешнее хранилище с версионированием.
- **Деплой**: liveness — `/health`; readiness стоит расширить проверкой готовности consumer'а; rolling update
  пересоздаёт окно, поэтому для шардированного кластера нужен stateful ownership и warmup.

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

**204 unit-теста + 3 fuzz-цели + 15 бенчмарков + 2 интеграционных теста (тег `integration`: pipeline и
мульти-реплика, второй требует `CLUSTER_REPLICA_URLS`). Покрытие:**

| Пакет | Тесты | Покрытие |
|-------|------:|---------:|
| `internal/storage` | 82 | 94.3% |
| `internal/api` | 32 | 94.3% |
| `internal/cluster` | 8 | 97.7% |
| `internal/consumer` | 31 | 87.1% |
| `internal/config` | 6 | 99.2% |
| `internal/observability` | 8 | 93.9% |
| `cmd/server` | 14 | 81.5% |
| `cmd/producer` | 7 | 49.2% |
| `cmd/loadtest` | 5 | 70.0% |
| `cmd/loadgen` | 11 | 83.4% |

- `storage`: StopList (персистентность, конкурентная запись, битый файл, ошибки загрузки/записи с сохранением
  in-memory состояния), AntiBot (пустой `user_id`, конкурентное создание корзины), RingBuffer (граница окна, скачок
  timestamp, single-flight кэш, пустой результат, кастомный бакет, лимиты длины query и уникальных ключей,
  window-метрики), `ShardedStorage` (стабильный роутинг query по FNV-1a, merge top-K с суммированием и сортировкой,
  общие стоп-лист/анти-бот, агрегация gauge-метрик, совпадение с single-shard, конкурентные Add/GetTop),
  Redis-адаптеры на miniredis (CRUD стоп-листа, видимость между репликами в пределах sync-интервала, fallback при
  недоступном Redis, гонка SMEMBERS с локальной записью и повтор GetAll, фильтрация пустых элементов, Lua Token
  Bucket: общий лимит, refill, конкурентность, TTL, fail-open, расчёт времени по Redis `TIME`), property-тесты
  инвариантов окна (сумма бакетов = агрегатор = totalEvents, старые события не влияют на топ, граница окна не
  затирает свежие данные) и `FuzzRingBufferInvariants`
- `api`: trending (валидация `limit`, cap 100, сортировка, JSON-ошибки), `/health`, `/openapi.yaml`, `/metrics`,
  stoplist CRUD (со слешем и без), сортировка слов, Bearer-авторизация, ротация write/read-токенов, read-only роль и
  fail-closed, лимит тела 4KB для POST/DELETE (`413`), `invalid_query`/JSON-ошибки, `X-Request-ID`
  (валидный/невалидный/сгенерированный), JSON access-логи, recoverer с JSON `500` и стеком, CORS (wildcard, точные
  origin, preflight, отключение), метрики middleware (исключение служебных путей, `unmatched`, in-flight gauge),
  pprof с авторизацией и без, ошибка `StopListStore` (Add/Remove) → JSON `500`, `/internal/top` (counts, limit,
  default/cap, Bearer-токен), глобальный провайдер и `partial` в `/api/v1/trending`
- `cluster`: merge локального top и пиров (суммы, сортировка, обрезка limit, проброс limit), `partial` при
  HTTP-ошибке/таймауте/невалидном JSON/отрицательном count, отсутствие пиров/limit 0, фильтрация нулевых count,
  ошибки создания запроса, метрики `merge_*` и peer up
- `consumer`: валидация и нормализация событий (пустой `query`, `timestamp ≤ 0`, клампинг будущего timestamp),
  дедупликация `event_id`, вытеснение LRU и метрики dedup, тестируемый цикл `Start` через fake reader,
  DLQ (payload без потерь, ошибка публикации → нет commit, retries), Redis-дедупликация между репликами/рестартом,
  TTL и fail-open, lag/queue метрики из `Reader.Stats()`; бенчмарки
  `HandleMessage` unique/duplicate; fuzz `FuzzHandleMessageRaw` (произвольные байты без паники, всё дошедшее до
  storage прошло валидацию) и `FuzzHandleMessageNormalized` (нормализация пустого query/timestamp, дедупликация,
  регрессия невалидного UTF-8 → U+FFFD)
- `config`: значения по умолчанию, env-переопределения (включая `KAFKA_BROKERS=a:9092,b:9092`, `KAFKA_DLQ_TOPIC`,
  `CONSUMER_DEDUP_TTL`, токены, OTel, `STORAGE_SHARDS`, `REDIS_URL`, `REDIS_KEY_PREFIX`,
  `REDIS_STOPLIST_SYNC_INTERVAL`, `PEER_URLS`, `INTERNAL_TOKEN`, `MERGE_TIMEOUT`), fallback битых значений и
  семантическая валидация (брокеры, пустые/пробельные topic/group, `DLQTopic == Topic`, лимиты, DLQ topic,
  dedup TTL, шарды 1..64, peer URL, merge timeout, Redis URL/prefix/interval, OTLP endpoint, sample ratio)
- `observability`: JSON-логгер и уровни, парсинг/нормализация OTLP endpoint, no-op без endpoint, реальный экспорт
  спанов в тестовый OTLP-сервер и shutdown
- `server`: graceful shutdown по сигналу, ошибка listener/`Serve`, ошибка валидации конфига до запуска ресурсов,
  ошибка setup tracing, неожиданная ошибка consumer, ошибка `Stop()`, полная обвязка (CORS, read/write-токены и
  ротация, pprof, request ID, трассировка, вызов cleanup хранилища), `buildStorage` в локальном шардированном и
  Redis-режиме (miniredis), ошибка `PING` Redis и ошибка инициализации хранилища до старта listener, конфигурация
  с `PEER_URLS`/`INTERNAL_TOKEN`/`MERGE_TIMEOUT`
- `producer`: структура батчей/сценариев, ожидания 9 accepted / 6 blocked_antibot, уникальность `event_id`,
  ключ `query` у сообщений, батчевая запись одним вызовом и проброс ошибок
- `loadgen`: валидация флагов и help, генерация valid/duplicate/poison с ключом `query`, hash-balancer, ошибки writer'а,
  отмена контекста, формат summary
- `loadtest`: валидация флагов, перцентили, успешный/ошибочный сценарии, ограничение RPS
- CI (GitHub Actions): `gofmt`, `go build`, `go vet`, `golangci-lint` v2.16.0 и `go test -race -cover` на каждый
  push/PR + отдельный job: `docker compose config`, сборка Docker-образа `app`, `promtool check rules` для алертов,
  стек Kafka + Redis + app, интеграционный тест Kafka → consumer → API (включая poison → DLQ), smoke-проверка
  (9 accepted / 6 blocked_antibot), проверка ключей анти-бота и dedup в Redis, короткий loadgen (5s) и короткий
  loadtest (3s, 20 воркеров, max error rate 0.01); отдельный job `cluster`: `docker compose -f docker-compose.yml
  -f docker-compose.cluster.yml config`, запуск Kafka (4 партиции) + Redis + app-a/app-b, ожидание health обоих и
  `TestMultiReplicaMerge` (disjoint локальные топы, глобальный merge и порядок на обеих репликах, проверка `401`
  на `/internal/top` без `INTERNAL_TOKEN`)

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
# Деградация: остановите app-b и проверьте partial=true на app-a
# docker stop <container app-b>; curl "http://localhost:18080/api/v1/trending?limit=3"
make cluster-down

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

Сервис сознательно сделан как MVP с честной границей возможностей: in-process шардирование окна и опциональное
разделяемое состояние стоп-листа/анти-бота через Redis, но не распределённый кластер и не persistence окна.

| Ограничение | Следствие | Что делать в production |
|-------------|-----------|--------------------------|
| Окно top-K только в памяти реплики и не персистится | рестарт/смерть реплики/rolling update теряет её окно; при ребалансе состояние не мигрирует, новая реплика считает партицию с нуля | stateful ownership, snapshot/transfer состояния и warmup окна, readiness с проверкой consumer'а |
| Горизонтальный масштаб: Kafka-партиции `hash(query)` + consumer group + `/internal/top` merge | реплики делят партиции и собирают глобальный top; при смерти пира возвращается `partial: true`; `PEER_URLS` статичен, global-кэша нет, fan-out на каждый запрос | service discovery/health-aware peers, глобальный кэш или отдельный aggregator, PDB и план ребалансов |
| `/internal/top` на том же порту, что и публичный API | без `INTERNAL_TOKEN` локальные счётчики query доступны любому, кто достучается до порта; неполный `PEER_URLS` даёт неполный топ без `partial` | отдельный internal-listener/ingress-политика, mTLS, автоматическая регистрация пиров |
| `STORAGE_MAX_UNIQUE_QUERIES` действует на шард и реплику | суммарная ёмкость кластера = `реплики × STORAGE_SHARDS × лимит`; на одну партицию приходится свой лимит | единый лимит на уровне кластера/координатора |
| Стоп-лист: локальный JSON-файл (1 writer) или Redis SET | локальный файл не годится для нескольких реплик; Redis-фильтрация eventual в пределах `REDIS_STOPLIST_SYNC_INTERVAL`, ошибки записи → `500` | версионируемый стоп-лист (БД/etcd + watch) и/или синхронная проверка на запросе |
| Анти-бот: локальный LRU или Redis Lua по паре `(user_id, query)` | в Redis-режиме fail-open при недоступном Redis; лимиты по пользователю на все запросы не общие; `trending_antibot_cache_size` не ведётся | Redis HA с мониторингом, отдельный ключ/лимит по `user_id`, fail-closed там, где важнее защита |
| Redis — опциональная внешняя зависимость | при `REDIS_URL` старт падает, если Redis недоступен (`PING` 3s); в работе возможна деградация fail-open | HA Redis (Sentinel/Cluster), AOF/репликация, алерты на доступность и латентность |
| Bearer-токены стоп-листа (write/read + ротация `*_PREVIOUS`) | нет полноценных ролей, per-user токенов и аудита | OAuth2/mTLS + RBAC, per-token scopes и аудит-лог |
| Дедупликация `event_id`: LRU в памяти или Redis SET NX EX с TTL `CONSUMER_DEDUP_TTL` | в Redis-режиме общая между репликами и переживает рестарт в пределах TTL; при недоступном Redis — fail-open (возможны дубли); без Redis рестарт/вытеснение LRU теряет память; маркер ставится до `storage.Add`/commit, поэтому падение в этом окне может привести к отбрасыванию повторной доставки как дубля (окно потери, требует идемпотентного хранилища для строгого at-least-once) | Redis HA, идемпотентное хранилище/транзакционный commit, compacted topic или окно по времени |
| DLQ хранит исходный payload в base64 (+33%) | compose ограничивает исходный топик 1MB, DLQ — 4MB (broker `message.max.bytes=4MB`), поэтому poison до 1MB помещается; сообщения >1MB от внешних продюсеров отклоняются source-топиком | лимит на размер сообщения в контракте, ссылка на объектное хранилище (hash/URI) для больших payload |
| Внутренние ручки `KAFKA_TOPIC`/`KAFKA_GROUP_ID`/`KAFKA_DLQ_TOPIC` | `DLQTopic == Topic` и пустые topic/group отклоняются на старте; `kafka-init` создаёт кастомные имена топиков из env | динамическое создание/проверка топиков вне compose (Terraform/оператор) |
| Окно и бакет меняются только через env + рестарт | нельзя динамически изменить окно без потери состояния | перезапуск с новым конфигом или версионирование снапшотов |
| `cmd/loadgen` даёт Kafka-поток (дубли/poison), `cmd/loadtest` — HTTP API; длительного soak на часы нет | e2e-замер 20s: ~9.4k сообщений, 0 ошибок loadgen, DLQ 460, consumer lag 0; access-лог на info синхронный (см. pprof) | длительный soak с SLO-бюджетами, асинхронный логгер и pprof до/после |
| Алерты без Alertmanager | нет уведомлений, только UI Prometheus | Alertmanager + маршруты в Telegram/Slack/PagerDuty |
| Нет полноценного HA и zero-downtime обновлений | реплик может быть несколько и API доступен при смерти пира (partial), но окно умершей реплики теряется, а rolling update пересоздаёт окно каждой реплики | stateful ownership и snapshot/warmup, readiness с проверкой consumer'а, PDB и контролируемый rolling update |

**Лицензия:** [MIT](LICENSE). Архитектурные решения и модель согласованности описаны в
[ADR-0001](docs/adr/0001-architecture-and-consistency.md),
[ADR-0002](docs/adr/0002-write-path-reliability.md) и
[ADR-0003](docs/adr/0003-horizontal-scaling.md).

**Куда развивать:** миграция/снапшоты окна и warmup партиций, service discovery пиров и health-aware маршрутизация,
стриминговая передача состояния при ребалансе, query velocity limit, Redis HA и Alertmanager, Helm-чарт и длительные
нагрузочные прогоны с Kafka-потоком. Уже реализованы: JSON-логи, request ID, опциональный OpenTelemetry, pprof,
OpenAPI 3.1, in-process шардирование, Redis-адаптеры стоп-листа/анти-бота/дедупликации, DLQ, Kafka-партиционирование
по `hash(query)` и горизонтальный merge top-K между репликами, property/fuzz-тесты и расширенный CI.
