# Trending TopK

[![CI](https://github.com/GuruProger/trending-topk/actions/workflows/ci.yml/badge.svg)](https://github.com/GuruProger/trending-topk/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)

**In-memory сервис топ-N поисковых запросов за последние 5 минут.** Читает поток из Kafka, агрегирует его в 300
односекундных бакетах, отдаёт топ из кэша за ~100 нс и защищается от накруток. Go 1.26, Kafka, Prometheus, Grafana —
весь стек поднимается одной командой `docker compose up -d --build`.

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
# 1. Собираем образ и поднимаем весь стек (Kafka, сервис, Prometheus, Grafana)
docker compose up -d --build

# 2. Отправляем демо-события (одноразовый producer)
docker compose --profile demo run --rm producer

# 3. Проверяем результат
curl "http://localhost:8080/api/v1/trending?limit=10"
```

> `kafka-init` — одноразовый контейнер: создаёт топик `search_events` до старта consumer'а и завершается с кодом `0`.
> Это исключает ситуацию, когда consumer вступает в группу раньше, чем появился топик, и навсегда остаётся с нулём
> партиций.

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
| Metrics    | http://localhost:8080/metrics| —                 |
| Prometheus | http://localhost:9090        | —                 |
| Grafana    | http://localhost:3000        | `admin` / `admin` |

### Конфигурация (env)

| Переменная | По умолчанию | Назначение |
|------------|--------------|------------|
| `SERVER_PORT` | `8080` | Порт HTTP API |
| `KAFKA_BROKERS` | `localhost:9092` | Адреса брокеров Kafka |
| `KAFKA_TOPIC` | `search_events` | Топик с событиями |
| `KAFKA_GROUP_ID` | `trending_service` | Consumer group |
| `STORAGE_CACHE_TTL` | `500ms` | TTL кэша топа |
| `ANTIBOT_CACHE_SIZE` | `100000` | Размер LRU-кэша анти-бота |
| `ANTIBOT_MAX_TOKENS` | `3` | Токенов на пару `(user_id, query)` |
| `ANTIBOT_REFILL_INTERVAL` | `2s` | Интервал восстановления токена |
| `ANTIBOT_TTL` | `5m` | TTL записи в LRU-кэше анти-бота |

Некорректные значения игнорируются и заменяются значениями по умолчанию.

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
│   ├── server/main.go              # Точка входа, graceful shutdown, /metrics
│   └── producer/main.go            # Mock-продюсер для тестирования
├── internal/
│   ├── api/
│   │   ├── handler.go              # Общая структура и регистрация роутов
│   │   ├── trending.go             # GET /api/v1/trending
│   │   ├── stoplist.go             # CRUD /api/v1/stoplist/
│   │   ├── metrics_middleware.go   # Prometheus middleware для HTTP
│   │   └── *_test.go               # HTTP-тесты хендлеров
│   ├── config/config.go            # Конфигурация
│   ├── consumer/
│   │   ├── kafka.go                # Kafka consumer с метриками
│   │   └── kafka_test.go           # Тесты валидации и нормализации событий
│   ├── metrics/metrics.go          # Определения всех Prometheus-метрик
│   ├── models/event.go             # Контракт SearchEvent
│   └── storage/
│       ├── storage.go              # Интерфейс TrendingStorage
│       ├── ring_buffer.go          # Sliding window + global aggregator
│       ├── stoplist.go             # Динамический стоп-лист
│       ├── antibot.go              # Token Bucket + LRU
│       ├── *_test.go               # Unit-тесты
│       └── *_bench_test.go         # Бенчмарки
├── monitoring/
│   ├── prometheus.yml              # Конфиг Prometheus
│   └── grafana/provisioning/       # Auto-provisioned datasources & dashboards
├── docs/screenshots/               # Скриншоты для README
├── Dockerfile                      # Multi-stage сборка server + producer
├── .dockerignore                   # Исключения для docker build context
├── docker-compose.yml              # Kafka KRaft + app + Prometheus + Grafana
├── .github/workflows/ci.yml        # CI: build + vet + test -race
├── go.mod
└── README.md
```

---

## 🏗 Архитектура

```mermaid
flowchart LR
    subgraph SearchService["Поисковый сервис"]
        S[Producer]
    end

    subgraph TrendingService["Trending Service"]
        K[Kafka Consumer] --> ST[Storage Layer]

        subgraph StorageLayer["Storage Layer"]
            SL[Stop-List] -->|filter| ADD[Add]
            AB[Anti-Bot LRU] -->|filter| ADD
            ADD --> RB["Ring Buffer<br/>300 buckets × 1s"]
            ADD --> AG[Global Aggregator]
        end

        ST --> API["HTTP API /trending"]
        API --> CACHE["(Cache TTL 500ms)"]
    end

    subgraph Observability
        PM[Prometheus]
        M["/metrics"]
        GF[Grafana]
    end

    S -->|search_events| K
    PM -.->|scrape| M
    GF --> PM
    M -.->|expose| ST
```

### Основные компоненты

| Компонент             | Назначение                                           |
|-----------------------|------------------------------------------------------|
| **Kafka Consumer**    | Читает поток событий с батчингом и graceful shutdown |
| **Storage Layer**     | In-memory хранилище со скользящим окном              |
| **Ring Buffer**       | 300 односекундных бакетов = 5-минутное окно          |
| **Global Aggregator** | Precomputed счётчики для O(1) чтения топа            |
| **Cache**             | TTL 500ms, снижает нагрузку на rebuild               |
| **Anti-Bot**          | Token Bucket + LRU для борьбы с накрутками           |
| **Stop-List**         | Динамический фильтр нежелательных слов               |

---

## 📦 Контракт данных (payload)

Формат сообщения в Kafka-топике `search_events`:

```json
{
  "query": "iphone 17",
  "timestamp": 1716800000000,
  "user_id": "usr_8a3f2b1c"
}
```

### Обоснование полей

| Поле        | Тип               | Зачем нужно                                                                                                                                                                                                                                         |
|-------------|-------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `query`     | `string`          | Основной объект агрегации — сам поисковый запрос                                                                                                                                                                                                    |
| `timestamp` | `int64` (Unix ms) | Позволяет корректно строить скользящее окно и обрабатывать **out-of-order** события из Kafka (partition rebalance, задержки сети). Не полагаемся на `kafka.Message.Time`, т.к. он отражает момент записи в топик, а не момент действия пользователя |
| `user_id`   | `string`          | Необходим для **анти-бота**: связка `(user_id, query)` позволяет отследить аномальную активность конкретного пользователя и отфильтровать накрутки. Без этого поля защититься от таргетированных атак невозможно. Пустой `user_id` допустим: такие события не лимитируются анти-ботом (стабильного идентификатора нет) |

### Почему **нет** `session_id` / `ip`?

Для MVP достаточно `user_id`. В production-версии можно добавить `session_id` для борьбы с неавторизованными ботами
и `ip` для сетевых rate-limiter'ов, но это усложнит контракт и увеличит объём данных в Kafka.

---

## 🔌 API

### `GET /api/v1/trending?limit=N`

Возвращает топ-N популярных запросов за последние 5 минут.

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

**Пример ошибки:**

```bash
curl -i "http://localhost:8080/api/v1/trending?limit=abc"
# HTTP/1.1 400 Bad Request
# Invalid limit parameter
```

### `GET /api/v1/stoplist/`

Возвращает текущий стоп-лист.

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

### `POST /api/v1/stoplist/`

Добавляет слово в стоп-лист.

**Пример запроса:**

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

### `DELETE /api/v1/stoplist/`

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
| `GET` | `200` | всегда |
| `POST` | `201` | слово добавлено |
| `DELETE` | `200` | слово удалено (идемпотентно) |
| `POST` / `DELETE` | `400` | пустое слово или невалидный JSON |

Слова тримятся по краям; повторные `POST`/`DELETE` не возвращают ошибку.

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

---

## 🎭 Бизнес-логика

### 1. Стоп-лист (Stop-List)

Реализован как `map[string]bool` с `sync.RWMutex`. Фильтрация происходит **до** захвата мьютекса хранилища — это снижает
lock contention на горячем пути.

```
SearchEvent → IsBlocked(query)? 
              ├─ Yes → drop + counter
              └─ No  → continue to storage
```

**Поведение:**

- Case-sensitive (как и поиск)
- Точное совпадение (без regex/подстрок) — для производительности
- Применяется ко всем входящим событиям, а не только к API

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
    - **Решение:** Храним `currentSecond` и корректно обрабатываем события из прошлого (в пределах окна) и отбрасываем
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

Измерения проводились на **Intel Core i5-9300HF @ 2.40GHz** через `go test -bench`.

> Это микробенчмарки ядра, а не нагрузочный тест end-to-end. Целевой **p99 < 5 ms** — требование ТЗ;
> под конкурентной нагрузкой он не измерялся (для этого нужны k6/vegeta + pprof).

### Unit Benchmarks

#### Ring Buffer (ядро системы)

| Benchmark                           | ns/op   | ops/sec  | Allocations      |
|-------------------------------------|---------|----------|------------------|
| `Add (single)`                      | 436     | 2.3M     | 1 alloc, 24 B    |
| `Add (parallel, 8 cores)`           | 661     | **1.5M** | 3 allocs, 50 B   |
| `GetTop Cached (parallel, 8 cores)` | **104** | **9.6M** | 1 alloc, 160 B   |
| `GetTop Rebuild`                    | 400,000 | 2.5K     | 10 allocs, 79 KB |

#### AntiBot (Token Bucket + LRU)

| Benchmark                   | ns/op | ops/sec |
|-----------------------------|-------|---------|
| `Allow (first request)`     | 1,599 | 625K    |
| `Allow (cached hit)`        | 288   | 3.5M    |
| `Allow (blocked)`           | 286   | 3.5M    |
| `Allow (parallel, 8 cores)` | 564   | 1.8M    |

#### StopList

| Benchmark                       | ns/op | ops/sec |
|---------------------------------|-------|---------|
| `IsBlocked (hit)`               | 36    | 27.8M   |
| `IsBlocked (miss)`              | 37    | 27.0M   |
| `IsBlocked (parallel, 8 cores)` | 80    | 12.5M   |

### Ключевые выводы

1. **Чтение (`GetTop`) масштабируется линейно** по количеству ядер благодаря `sync.RWMutex`. Это критично для сценария
   «чтений в 50 раз больше записей».
2. **Запись (`Add`) не масштабируется** — bottleneck в глобальном `sync.Mutex`. Это компромисс ради простоты
   инкрементального агрегатора. 1.5M ops/sec на одном инстансе — избыточно для большинства сценариев (Kafka consumer
   обычно работает в 1 горутину на партицию).
3. **StopList практически бесплатный** — 36ns/op, что на порядок быстрее самой операции `Add`.
4. **`rebuildCache` тяжёлый (400μs), но редкий** — благодаря cacheTTL 500ms он происходит максимум 2 раза в секунду на
   инстанс, не влияя на общую латенсию.

---

## 📊 Мониторинг

Сервис экспортирует **11 метрик Prometheus**, сгруппированных по назначению.

### Business-метрики

- `trending_events_processed_total{status}` — статусы
  обработки: `accepted`, `blocked_stoplist`, `blocked_antibot`, `outdated`, `invalid_query`, `invalid_json`
- `trending_antibot_blocked_total` — счётчик отфильтрованных анти-ботом запросов

### Performance-метрики

- `trending_api_request_duration_seconds{method,path,status}` — гистограмма латенсии API (бакеты от 500мкс)
- `trending_api_requests_total{method,path,status}` — общее количество HTTP-запросов
- `trending_consumer_processing_duration_seconds` — время обработки одного Kafka-сообщения
- `trending_kafka_message_lag_seconds` — отставание от реального времени
- `trending_cache_rebuild_duration_seconds` — время самой тяжёлой операции

### Resource-метрики

- `trending_storage_unique_queries` — уникальных запросов в окне
- `trending_storage_total_events` — суммарное количество событий в окне
- `trending_antibot_cache_size` — размер LRU-кэша анти-бота
- `trending_stoplist_size` — размер стоп-листа

**Плюс автоматически:** Go runtime метрики (goroutines, memory, GC) через `promhttp`.

### Полезные PromQL-запросы

```promql
# RPS обработки по статусам
sum by (status) (rate(trending_events_processed_total[1m]))

# p99 латентности API за 5 минут
histogram_quantile(0.99, sum by (le) (rate(trending_api_request_duration_seconds_bucket[5m])))

# Сколько событий сейчас в окне
trending_storage_total_events
```

### Готовый Grafana-дашборд

Docker-compose автоматически поднимает Grafana с provisioned дашбордом **«Trending TopK Service»**, содержащим 7 ключевых
панелей:

- Events Processing Rate по статусам
- API Request Duration (p95, p99)
- Storage Metrics (unique queries, total events)
- Cache Rebuild Duration (p99)
- Kafka Message Lag (p95)
- Anti-Bot Cache Size & Stop List Size

Скриншот дашборда — в [начале README](#trending-topk).

---

## 🧪 Тестирование

```bash
# Все unit-тесты (storage, api, consumer)
go test ./... -race -cover

# Подробный вывод
go test ./... -v

# Бенчмарки ядра (storage)
go test -bench=. -benchmem ./internal/storage/... -v

# Параллельные бенчмарки на разных CPU
go test -bench=Parallel -benchmem -cpu=1,2,4,8 ./internal/storage/... -v
```

**61 тест + 13 бенчмарков. Покрытие:**

| Пакет | Тесты | Покрытие |
|-------|------:|---------:|
| `internal/storage` | 42 | 95.2% |
| `internal/api` | 10 | 71.4% |
| `internal/consumer` | 6 | 32.4% |
| `internal/config` | 3 | 94.4% |

- `storage`: StopList, AntiBot (включая пустой `user_id` и конкурентное создание корзины) и RingBuffer (включая
  границу окна, скачок timestamp, single-flight пересборку кэша и кэширование пустого результата)
- `api`: trending (валидация `limit`, cap 100, сортировка), `/health`, stoplist CRUD (со слешем и без), сортировка слов
- `consumer`: валидация и нормализация событий (пустой `query`, `timestamp ≤ 0`, клампинг будущего timestamp)
- `config`: значения по умолчанию и переопределения через env
- CI (GitHub Actions): build + vet + test -race на каждый push и pull request

### E2E-проверка

```bash
docker compose up -d --build
docker compose --profile demo run --rm producer
curl -s "http://localhost:8080/api/v1/trending?limit=5"
curl -s http://localhost:8080/metrics | grep trending_
```

Ожидаемо: непустой топ, `accepted + blocked_antibot` равно числу отправленных событий, Prometheus target
`app:8080` — `up`, дашборд Grafana заполнен.

---

## 🧭 Ограничения и развитие

Сервис сознательно сделан как MVP. Что важно знать:

| Ограничение | Следствие | Что делать в production |
|-------------|-----------|--------------------------|
| Состояние только в памяти | инстанс нельзя масштабировать горизонтально без партиционирования | шардирование по `query` или внешнее хранилище (Redis, ClickHouse) |
| Стоп-лист не персистится | после рестарта пуст | хранить в БД/конфиге + audit log |
| Нет авторизации на stoplist API | любой может менять стоп-лист | mTLS/OAuth2, RBAC |
| At-least-once Kafka | возможен двойной учёт при rebalance | дедупликация по `event_id` |
| Размер окна и бакета (5m/1s) заданы в коде | окно не меняется через env | вынести `WINDOW_SIZE`/`BUCKET_SIZE` в конфиг при необходимости |
| Нет нагрузочного теста | p99 < 5 ms не подтверждён под нагрузкой | k6/vegeta + pprof, SLO-алерты |
| Один инстанс | нет HA | несколько реплик + leader election/шардирование |

**Куда развивать:** persistence истории, query velocity limit, Helm-чарт, OpenTelemetry-трейсинг, алерты на
`trending_kafka_message_lag_seconds` и `trending_cache_rebuild_duration_seconds`.

