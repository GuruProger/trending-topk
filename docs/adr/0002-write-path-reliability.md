# ADR-0002: DLQ, разделяемая дедупликация event_id и lag-метрики consumer'а

- **Статус:** принято
- **Дата:** 2026-12-19
- **Контекст:** Kafka даёт at-least-once доставку. Раньше consumer использовал
  `ReadMessage` (offset коммитился до обработки), дедупликация жила только в LRU
  процесса, а битые сообщения просто пропадали без DLQ и без явной диагностики.

## Решения

### 1. Явный commit offset после обработки

- Consumer использует `FetchMessage` + `CommitMessages` (с 3 повторами и
  задержкой 50ms). Offset коммитится только после успешной обработки события,
  отбрасывания дубля или успешной публикации poison-сообщения в DLQ.
- Если публикация в DLQ не удалась, offset не коммитится, а `Start` возвращает
  ошибку: сервис перезапускается и сообщение обрабатывается повторно, а не
  теряется молча. Ценой возможной повторной доставки в DLQ (at-least-once).

### 2. Dead-letter topic

- `invalid_json` и `invalid_query` публикуются в `KAFKA_DLQ_TOPIC`
  (по умолчанию `search_events_dlq`, пусто — DLQ выключен) через `kafka.Writer`.
- `DeadLetter` содержит `reason`, `error`, `source_topic/partition/offset`,
  `failed_at` и `payload` (`[]byte` → base64 в JSON), поэтому исходные байты,
  включая невалидный UTF-8, сохраняются без потерь.
- Метрики: `trending_dlq_messages_total{reason}`,
  `trending_dlq_publish_errors_total`; алерты на ошибки и высокую долю poison.

### 3. Дедупликация event_id

- Интерфейс `DedupStore` разделён на `Check(ctx, eventID)` и
  `Remember(ctx, eventID)`: проверка выполняется до обработки, маркер ставится
  только после успешного commit offset (P0-исправление порядка).
- Без `REDIS_URL` — локальный LRU (`CONSUMER_DEDUP_CACHE_SIZE`, по умолчанию
  100000), как раньше.
- С `REDIS_URL` — `RedisDedup`: `Check` через `EXISTS`, `Remember` через
  `SET <prefix>:dedup:<sha256(event_id)> 1 NX EX CONSUMER_DEDUP_TTL`
  (по умолчанию 1h), таймаут операции 500ms. Ключ хешируется, чтобы длина
  `event_id` не влияла на память. Дедупликация становится общей для реплик и
  переживает рестарт в пределах TTL.
- При ошибке Redis — fail-open: событие пропускается дальше, инкрементируется
  `trending_dedup_errors_total` и пишется warning; приоритет доступности.
- События без `event_id` не дедуплицируются (обратная совместимость).

### 4. Lag, очередь и backpressure

- `KafkaConsumer` периодически (5с) читает `kafka.Reader.Stats()` и обновляет
  gauge `trending_kafka_consumer_lag_messages`, `_queue_length`,
  `_queue_capacity` и счётчики `_fetches_total`, `_messages_total`,
  `_fetch_errors_total`, `_rebalances_total`.
- Дополнительно `KafkaLagSource` через `kafka.Client` (`Metadata` +
  `ListOffsets` LastOffset + `OffsetFetch` группы) считает точный lag каждой
  партиции: `high_watermark - committed_offset` (клампится к 0; для партиции без
  committed offset при `FirstOffset` lag равен high watermark, при `LastOffset` —
  0). Обновляются `trending_kafka_partition_lag_messages{topic,partition}`,
  `trending_kafka_partition_high_watermark{topic,partition}`,
  `trending_kafka_partition_committed_offset{topic,partition}`, а сумма точных lag
  пишется в `trending_kafka_consumer_lag_messages`. При ошибке запроса остаётся
  fallback из `Reader.Stats().Lag` и растёт
  `trending_kafka_partition_lag_errors_total`.
- `cmd/loadgen` генерирует Kafka-поток с заданным rate, дублями и poison для
  soak-проверок; сообщения ключуются `query`, а writer использует `kafka.Hash`
  (подготовка к партиционированию по query). Compose-профиль `loadgen` и
  Makefile-цель `loadgen` упрощают запуск.

## Последствия и ограничения

- DLQ и дедупликация не дают ровно-once: при сбое между публикацией в DLQ и
  commit offset запись в DLQ может повториться; при недоступном Redis дубли
  event_id могут пройти в storage.
- Точный lag запрашивается каждые 5с с таймаутом 3с; при недоступности Kafka
  используется fallback-оценка из `Reader.Stats()`. Запрос отражает состояние
  всей группы (не только назначенных реплике партиций).
- `trending_dedup_cache_size` отражает локальный LRU и в Redis-режиме не ведётся.

## Уточнения по итогам ревью (2026-12-19)

- **DLQ и topic names.** `KAFKA_DLQ_TOPIC == KAFKA_TOPIC` и пустые/пробельные
  `KAFKA_TOPIC`/`KAFKA_GROUP_ID` теперь отклоняются валидацией конфига; `kafka-init`
  создаёт кастомные `KAFKA_TOPIC`/`KAFKA_DLQ_TOPIC` из env.
- **Размер DLQ.** Payload в base64 занимает примерно на 33% больше исходного.
  В compose broker принимает сообщения до 4MB, source-топик ограничен 1MB
  (`max.message.bytes=1048588`), DLQ — 4MB, поэтому poison из source-топика
  помещается в DLQ. Для очень больших payload нужен внешний blob-store (не реализован).
- **Порядок дедупликации (исправлено в P0).** `Check` выполняется до обработки, а
  `Remember` (Redis `SET NX EX` / LRU) — только после успешного commit offset.
  Падение между обработкой и commit приводит к повторной доставке после рестарта
  и повторному `storage.Add`, а не к ложному пропуску события. Обратная сторона
  trade-off: при падении после `storage.Add`, но до `Remember`, событие может
  быть учтено дважды (at-least-once); при ошибке `Remember` consumer продолжает
  работу fail-open и инкрементирует `trending_dedup_errors_total`.
- **Семантика lag-метрики (исправлено в P0).** `kafka.Reader.Stats().Lag` остаётся
  fallback-оценкой, но основной источник — `KafkaLagSource` (`ListOffsets` +
  `OffsetFetch`), дающий точный per-partition lag; сумма пишется в
  `trending_kafka_consumer_lag_messages`, а алерты `TrendingKafkaConsumerLagHigh` /
  `TrendingKafkaPartitionLagHigh` / `TrendingKafkaLagSourceErrors` опираются на
  новые метрики.
- **`loadgen -h`.** Help теперь печатается в stderr и завершает процесс с кодом 0
  (`flag.ErrHelp`), ошибки флагов — с кодом 2.
