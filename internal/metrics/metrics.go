package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Business метрики

// EventsProcessedTotal считает все входящие поисковые события с разбивкой по статусам.
// status: accepted | blocked_stoplist | blocked_antibot | outdated
// Ключевая метрика для понимания, какой процент трафика мы реально учитываем.
var EventsProcessedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "events_processed_total",
		Help:      "Total number of incoming search events by processing status",
	},
	[]string{"status"},
)

// AntiBotBlockedTotal считает запросы, отфильтрованные анти-ботом.
// Отделена от EventsProcessedTotal для удобства построения алертов
// (например, "если заблокировано > 50% за минуту - идет атака").
var AntiBotBlockedTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "antibot_blocked_total",
		Help:      "Total number of requests blocked by anti-bot",
	},
)

// Performance метрики

// APIRequestDuration измеряет латенсию HTTP-запросов.
// Границы бакетов от 500мкс до 500мс покрывают типичный диапазон in-memory операций.
var APIRequestDuration = promauto.NewHistogramVec(
	prometheus.HistogramOpts{
		Namespace: "trending",
		Name:      "api_request_duration_seconds",
		Help:      "HTTP request duration in seconds",
		Buckets:   []float64{0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5},
	},
	[]string{"method", "path", "status"},
)

// APIRequestsTotal считает количество HTTP-запросов к API.
// Нужно для анализа соотношения read/write нагрузки.
var APIRequestsTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "api_requests_total",
		Help:      "Total number of HTTP requests to API",
	},
	[]string{"method", "path", "status"},
)

// ConsumerProcessingDuration измеряет время обработки одного Kafka-сообщения.
// Показывает, насколько тяжелая операция storage.Add().
// Если p99 начнет расти - значит структура данных деградирует с ростом объема.
var ConsumerProcessingDuration = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Namespace: "trending",
		Name:      "consumer_processing_duration_seconds",
		Help:      "Time to process a single Kafka message",
		Buckets:   []float64{0.00001, 0.00005, 0.0001, 0.0005, 0.001, 0.005, 0.01},
	},
)

// KafkaMessageLag показывает разницу между timestamp события и временем обработки.
// Если метрика растет - consumer не успевает за реальным временем.
var KafkaMessageLag = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Namespace: "trending",
		Name:      "kafka_message_lag_seconds",
		Help:      "Time difference between event timestamp and processing time",
		Buckets:   []float64{0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60},
	},
)

// CacheRebuildDuration измеряет время пересборки кэша топа.
// Самая тяжелая операция в системе (snapshot + sort).
// Если p99 > 10мс - нужно увеличивать cacheTTL или оптимизировать сортировку.
var CacheRebuildDuration = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Namespace: "trending",
		Name:      "cache_rebuild_duration_seconds",
		Help:      "Time to rebuild the top queries cache",
		Buckets:   []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1},
	},
)

// Resource метрики

// UniqueQueriesCount отражает количество уникальных запросов в скользящем окне.
var UniqueQueriesCount = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "storage_unique_queries",
		Help:      "Number of unique queries currently in the sliding window",
	},
)

// TotalEventsCount показывает суммарное количество событий в окне (сумма всех count).
// Важно для оценки объема данных в памяти, а не только разнообразия запросов.
var TotalEventsCount = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "storage_total_events",
		Help:      "Total number of events currently in the sliding window",
	},
)

// AntiBotCacheSize показывает текущий размер LRU-кэша анти-бота.
var AntiBotCacheSize = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "antibot_cache_size",
		Help:      "Current number of entries in anti-bot LRU cache",
	},
)

// StopListSize отражает количество слов в стоп-листе.
var StopListSize = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "stoplist_size",
		Help:      "Current number of words in the stoplist",
	},
)

// APIInFlightRequests показывает количество одновременно обрабатываемых HTTP-запросов.
// Помогает оценивать конкурентность и выбирать лимиты/таймауты.
var APIInFlightRequests = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "api_in_flight_requests",
		Help:      "Current number of in-flight HTTP requests",
	},
)

// StorageWindowSeconds — настроенный размер скользящего окна в секундах.
var StorageWindowSeconds = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "storage_window_seconds",
		Help:      "Configured sliding window size in seconds",
	},
)

// StorageBucketCount — количество бакетов в скользящем окне.
var StorageBucketCount = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "storage_buckets",
		Help:      "Number of buckets in the sliding window",
	},
)

// StorageMaxUniqueQueries — настроенный лимит уникальных запросов в окне.
var StorageMaxUniqueQueries = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "storage_max_unique_queries",
		Help:      "Configured maximum number of unique queries in the sliding window",
	},
)

// DedupCacheSize показывает текущий размер LRU-кэша дедупликации event_id.
var DedupCacheSize = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "dedup_cache_size",
		Help:      "Current number of entries in the consumer deduplication LRU cache",
	},
)

// DedupCacheHitsTotal считает повторно доставленные event_id.
var DedupCacheHitsTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "dedup_cache_hits_total",
		Help:      "Total number of duplicate event_id detected by the deduplication cache",
	},
)

// DedupCacheMissesTotal считает новые event_id, добавленные в кэш дедупликации.
var DedupCacheMissesTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "dedup_cache_misses_total",
		Help:      "Total number of new event_id added to the deduplication cache",
	},
)

// KafkaConsumerLagMessages — оценка fetch lag reader'а в сообщениях.
// Источник: kafka.Reader.Stats().Lag (для group-reader это lag последней
// полученной партиции, а не сумма по consumer group); обновляется периодически.
var KafkaConsumerLagMessages = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "kafka_consumer_lag_messages",
		Help:      "Estimated fetch lag in messages reported by the Kafka reader (last fetched partition for group readers)",
	},
)

// KafkaConsumerQueueLength — текущее заполнение внутренней очереди reader'а.
// Рост вместе с queue capacity показывает backpressure на consumer.
var KafkaConsumerQueueLength = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "kafka_consumer_queue_length",
		Help:      "Current number of messages buffered in the Kafka reader queue",
	},
)

// KafkaConsumerQueueCapacity — ёмкость внутренней очереди reader'а.
var KafkaConsumerQueueCapacity = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "kafka_consumer_queue_capacity",
		Help:      "Capacity of the Kafka reader queue",
	},
)

// KafkaConsumerFetchesTotal — число fetch-операций reader'а (по данным Stats).
var KafkaConsumerFetchesTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "kafka_consumer_fetches_total",
		Help:      "Total number of fetch operations performed by the Kafka reader",
	},
)

// KafkaConsumerFetchErrorsTotal — ошибки чтения/fetch Kafka reader'а.
var KafkaConsumerFetchErrorsTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "kafka_consumer_fetch_errors_total",
		Help:      "Total number of errors reported by the Kafka reader",
	},
)

// KafkaConsumerRebalancesTotal — количество ребалансов consumer group.
var KafkaConsumerRebalancesTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "kafka_consumer_rebalances_total",
		Help:      "Total number of consumer group rebalances reported by the Kafka reader",
	},
)

// KafkaConsumerMessagesTotal — число сообщений, прочитанных reader'ом.
var KafkaConsumerMessagesTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "kafka_consumer_messages_total",
		Help:      "Total number of messages fetched from Kafka by the reader",
	},
)

// DLQMessagesTotal считает сообщения, успешно отправленные в dead-letter topic.
var DLQMessagesTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "dlq_messages_total",
		Help:      "Total number of poison messages published to the dead-letter topic",
	},
	[]string{"reason"},
)

// DLQPublishErrorsTotal считает ошибки публикации в DLQ.
// Рост означает риск потери poison-сообщения, поэтому consumer останавливается с ошибкой.
var DLQPublishErrorsTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "dlq_publish_errors_total",
		Help:      "Total number of failed attempts to publish a poison message to the DLQ",
	},
)

// DedupErrorsTotal считает ошибки внешнего хранилища дедупликации (например, Redis).
// При ошибке дедупликация работает fail-open: событие пропускается дальше.
var DedupErrorsTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "dedup_errors_total",
		Help:      "Total number of errors from the external event deduplication store",
	},
)

// MergeRequestsTotal считает запросы к репликам-пирам для сетевого merge top-K.
var MergeRequestsTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "merge_requests_total",
		Help:      "Total number of peer top-K merge requests by peer and status",
	},
	[]string{"peer", "status"},
)

// MergePeerUp отражает результат последнего запроса к пиру (1 — успех, 0 — ошибка).
var MergePeerUp = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "merge_peer_up",
		Help:      "Whether the last top-K merge request to a peer replica succeeded (1) or failed (0)",
	},
	[]string{"peer"},
)

// MergePartialResultsTotal считает глобальные top-K, собранные с частичными ошибками пиров.
var MergePartialResultsTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "merge_partial_results_total",
		Help:      "Total number of global top-K responses served with partial peer results",
	},
)

// MergeDurationSeconds — длительность сетевого merge top-K (включая локальный вклад).
var MergeDurationSeconds = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Namespace: "trending",
		Name:      "merge_duration_seconds",
		Help:      "Duration of global top-K merge across replicas",
		Buckets:   []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	},
)

// KafkaPartitionLagMessages — точный lag партиции топика для consumer group:
// high watermark (ListOffsets LastOffset) минус committed offset (OffsetFetch).
var KafkaPartitionLagMessages = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "kafka_partition_lag_messages",
		Help:      "Exact per-partition lag in messages (high watermark minus committed offset of the consumer group)",
	},
	[]string{"topic", "partition"},
)

// KafkaPartitionHighWatermark — high watermark партиции (next offset to be written).
var KafkaPartitionHighWatermark = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "kafka_partition_high_watermark",
		Help:      "High watermark offset of the Kafka partition",
	},
	[]string{"topic", "partition"},
)

// KafkaPartitionCommittedOffset — committed offset группы для партиции (-1, если не коммитился).
var KafkaPartitionCommittedOffset = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "kafka_partition_committed_offset",
		Help:      "Committed offset of the consumer group for the Kafka partition (-1 when not committed)",
	},
	[]string{"topic", "partition"},
)

// KafkaPartitionLagErrorsTotal — ошибки запросов точного per-partition lag.
var KafkaPartitionLagErrorsTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "kafka_partition_lag_errors_total",
		Help:      "Total number of errors while querying exact per-partition lag from Kafka",
	},
)

// WindowSnapshotDuration измеряет время снятия и сохранения снапшота окна.
var WindowSnapshotDuration = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Namespace: "trending",
		Name:      "window_snapshot_duration_seconds",
		Help:      "Duration of taking and saving a sliding-window snapshot",
		Buckets:   []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
	},
)

// WindowSnapshotTotal считает результаты попыток снапшота/восстановления окна.
var WindowSnapshotTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "window_snapshot_total",
		Help:      "Total number of window snapshot operations by result (saved, restored, empty, stale, error)",
	},
	[]string{"result"},
)

// WindowSnapshotRestoredQueries — число query, восстановленных из снапшота при старте.
var WindowSnapshotRestoredQueries = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "window_snapshot_restored_queries",
		Help:      "Number of unique queries restored from the last window snapshot",
	},
)

// WindowSnapshotLastSuccessTimestamp — unix-время последнего успешного снапшота.
var WindowSnapshotLastSuccessTimestamp = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "window_snapshot_last_success_timestamp_seconds",
		Help:      "Unix timestamp of the last successful window snapshot save",
	},
)

// WindowSnapshotSizeBytes — размер последнего сохранённого снапшота в байтах.
var WindowSnapshotSizeBytes = promauto.NewGauge(
	prometheus.GaugeOpts{
		Namespace: "trending",
		Name:      "window_snapshot_size_bytes",
		Help:      "Size in bytes of the last serialized window snapshot",
	},
)

// APIRequestsRateLimitedTotal — запросы, отклонённые rate limiter'ом (429).
var APIRequestsRateLimitedTotal = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "trending",
		Name:      "api_rate_limited_requests_total",
		Help:      "Total number of API requests rejected by the rate limiter (HTTP 429)",
	},
)
