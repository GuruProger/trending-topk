package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/storage"
)

// maxFutureSkew — максимально допустимое опережение timestamp события
// относительно часов сервера. Всё, что дальше, клампится к текущему времени:
// иначе одно «событие из будущего» сдвигает окно и ломает скользящую агрегацию
// (или вешает Add на миллионах итерациях).
const maxFutureSkew = 60 * time.Second

// defaultDedupCacheSize — размер LRU-кэша event_id по умолчанию.
const defaultDedupCacheSize = 100000

// consumerStatsInterval — период обновления метрик lag/очереди из Reader.Stats().
var consumerStatsInterval = 5 * time.Second

// commitRetryAttempts и commitRetryDelay задают повторы синхронного commit offset.
const (
	commitRetryAttempts = 3
	commitRetryDelay    = 50 * time.Millisecond
)

// messageReader абстрагирует чтение из Kafka, чтобы цикл consumer'а
// можно было тестировать без реального брокера.
type messageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Stats() kafka.ReaderStats
	Close() error
}

type KafkaConsumer struct {
	reader  messageReader
	storage storage.TrendingStorage

	// dedup хранит обработанные event_id. nil означает, что дедупликация отключена.
	dedup DedupStore
	// dlq публикует poison-сообщения; nil означает, что DLQ выключен.
	dlq DeadLetterPublisher
	// lagSource считает точный per-partition lag группы; nil — только Reader.Stats().
	lagSource LagSource
}

// Option настраивает KafkaConsumer.
type Option func(*KafkaConsumer)

// WithDedupCacheSize задает размер локального LRU-кэша для дедупликации event_id.
// Нулевое или отрицательное значение сбрасывается к значению по умолчанию.
func WithDedupCacheSize(size int) Option {
	return func(c *KafkaConsumer) {
		c.dedup = NewLocalDedup(size)
	}
}

// WithDedupStore подменяет хранилище дедупликации (например, RedisDedup).
func WithDedupStore(store DedupStore) Option {
	return func(c *KafkaConsumer) {
		if store != nil {
			c.dedup = store
		}
	}
}

// WithDLQPublisher включает отправку poison-сообщений в DLQ.
func WithDLQPublisher(publisher DeadLetterPublisher) Option {
	return func(c *KafkaConsumer) {
		c.dlq = publisher
	}
}

// WithLagSource подменяет источник точного per-partition lag (например, в тестах).
// Nil отключает точный lag и оставляет оценку из Reader.Stats().Lag.
func WithLagSource(source LagSource) Option {
	return func(c *KafkaConsumer) {
		c.lagSource = source
	}
}

// NewKafkaConsumer создает consumer.
// startOffset задает, откуда читать при отсутствии сохраненного offset у группы:
// kafka.FirstOffset (-2) — с начала топика, kafka.LastOffset (-1) — только новые сообщения.
func NewKafkaConsumer(brokers []string, topic, groupID string, startOffset int64, store storage.TrendingStorage, opts ...Option) *KafkaConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:         brokers,
		GroupID:         groupID,
		Topic:           topic,
		StartOffset:     startOffset,
		MinBytes:        1e3,             // Минимальный размер батча (1KB)
		MaxBytes:        10e6,            // Максимальный размер батча (10MB)
		MaxWait:         1 * time.Second, // Максимальное время ожидания батча
		CommitInterval:  0,               // синхронный commit после обработки
		ReadLagInterval: consumerStatsInterval,
	})
	c := &KafkaConsumer{
		reader:    reader,
		storage:   store,
		lagSource: NewKafkaLagSource(brokers, topic, groupID, startOffset),
	}
	WithDedupCacheSize(defaultDedupCacheSize)(c)
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// Start запускает чтение сообщений в бесконечном цикле.
// Блокирует выполнение до вызова Stop или отмены контекста.
// Offset коммитится только после успешной обработки сообщения (включая
// успешную отправку poison-сообщения в DLQ): используется FetchMessage +
// CommitMessages вместо auto-commit ReadMessage.
func (c *KafkaConsumer) Start(ctx context.Context) error {
	slog.Info("kafka consumer запущен")

	statsCtx, cancelStats := context.WithCancel(ctx)
	defer cancelStats()
	go c.reportStats(statsCtx)

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			// Контекст отменен - завершаем работу
			if ctx.Err() != nil {
				slog.Info("kafka consumer остановлен")
				//nolint:nilerr // отмена контекста — штатное завершение по graceful shutdown
				return nil
			}
			slog.Error("ошибка чтения из kafka", "error", err)
			continue
		}

		eventID, err := c.handleMessageContext(ctx, msg)
		if err != nil {
			if ctx.Err() != nil {
				slog.Info("kafka consumer остановлен во время обработки сообщения")
				return nil
			}
			slog.Error("ошибка обработки сообщения, consumer останавливается",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", err)
			return fmt.Errorf("обработка сообщения %s[%d]@%d: %w", msg.Topic, msg.Partition, msg.Offset, err)
		}

		if err := c.commitMessage(ctx, msg); err != nil {
			if ctx.Err() != nil {
				slog.Info("kafka consumer остановлен во время commit offset")
				return nil
			}
			slog.Error("не удалось закоммитить offset",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", err)
			return fmt.Errorf("commit offset %s[%d]@%d: %w", msg.Topic, msg.Partition, msg.Offset, err)
		}
		// Маркер event_id ставится только после commit: падение раньше приводит
		// к повторной доставке, а не к ложному пропуску события (at-least-once).
		c.rememberEvent(ctx, eventID)
	}
}

func (c *KafkaConsumer) commitMessage(ctx context.Context, msg kafka.Message) error {
	var lastErr error
	for attempt := 0; attempt < commitRetryAttempts; attempt++ {
		if err := c.reader.CommitMessages(ctx, msg); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt < commitRetryAttempts-1 {
			timer := time.NewTimer(commitRetryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return lastErr
}

// reportStats периодически обновляет gauge/counter метрики из Reader.Stats().
func (c *KafkaConsumer) reportStats(ctx context.Context) {
	ticker := time.NewTicker(consumerStatsInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.updateStatsMetrics(c.reader.Stats())
			// Точный per-partition lag перекрывает оценку Reader.Stats().Lag;
			// при ошибке запроса остаётся значение из Stats.
			c.reportPartitionLag(ctx)
		}
	}
}

// updateStatsMetrics переносит дельты Reader.Stats() в Prometheus метрики.
// Reader.Stats() возвращает счётчики с момента предыдущего вызова.
func (c *KafkaConsumer) updateStatsMetrics(stats kafka.ReaderStats) {
	metrics.KafkaConsumerLagMessages.Set(float64(stats.Lag))
	metrics.KafkaConsumerQueueLength.Set(float64(stats.QueueLength))
	metrics.KafkaConsumerQueueCapacity.Set(float64(stats.QueueCapacity))
	if stats.Fetches > 0 {
		metrics.KafkaConsumerFetchesTotal.Add(float64(stats.Fetches))
	}
	if stats.Errors > 0 {
		metrics.KafkaConsumerFetchErrorsTotal.Add(float64(stats.Errors))
	}
	if stats.Rebalances > 0 {
		metrics.KafkaConsumerRebalancesTotal.Add(float64(stats.Rebalances))
	}
	if stats.Messages > 0 {
		metrics.KafkaConsumerMessagesTotal.Add(float64(stats.Messages))
	}
}

// handleMessage обрабатывает value одного Kafka-сообщения без метаданных.
// Используется в unit/fuzz-тестах и бенчмарках; Start вызывает handleMessageContext.
// В отличие от Start, unit-путь запоминает event_id сразу после обработки.
func (c *KafkaConsumer) handleMessage(value []byte) error {
	eventID, err := c.handleMessageContext(context.Background(), kafka.Message{Value: value})
	if err == nil && eventID != "" {
		c.rememberEvent(context.Background(), eventID)
	}
	return err
}

// handleMessageContext обрабатывает одно Kafka-сообщение и возвращает event_id,
// который нужно запомнить в dedup после успешного commit offset (пусто, если
// событие не принято, дубль или poison).
// Возвращает ошибку только при невозможности доставить poison-сообщение в DLQ:
// в этом случае offset не коммитится, consumer останавливается, чтобы не потерять данные.
func (c *KafkaConsumer) handleMessageContext(ctx context.Context, msg kafka.Message) (string, error) {
	var event models.SearchEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		slog.Warn("ошибка десериализации сообщения", "error", err)
		// Считаем битые сообщения отдельно, чтобы замечать проблемы со смежным сервисом
		metrics.EventsProcessedTotal.WithLabelValues("invalid_json").Inc()
		return "", c.publishDLQ(ctx, msg, "invalid_json", err.Error())
	}

	// Валидируем и нормализуем событие перед обработкой.
	// Делаем это до замера лага, чтобы не искажать метрику невалидными данными.
	if !c.validateAndNormalize(&event) {
		return "", c.publishDLQ(ctx, msg, "invalid_query", "query is empty")
	}

	// Дедупликация повторной доставки из Kafka (at-least-once).
	if c.isDuplicate(ctx, event.EventID) {
		metrics.EventsProcessedTotal.WithLabelValues("duplicate").Inc()
		return "", nil
	}

	// Измеряем лаг - разницу между timestamp события и временем его обработки.
	// Если эта метрика растёт, значит consumer не успевает за потоком.
	lag := time.Since(time.UnixMilli(event.Timestamp)).Seconds()
	if lag >= 0 {
		metrics.KafkaMessageLag.Observe(lag)
	}

	// Замеряем время выполнения storage.Add() - самой горячей операции на пути записи.
	// p99 этой метрики покажет, деградирует ли in-memory структура с ростом данных.
	start := time.Now()
	c.storage.Add(event)
	metrics.ConsumerProcessingDuration.Observe(time.Since(start).Seconds())
	return event.EventID, nil
}

// publishDLQ отправляет poison-сообщение в DLQ, если publisher настроен.
func (c *KafkaConsumer) publishDLQ(ctx context.Context, msg kafka.Message, reason, errText string) error {
	if c.dlq == nil {
		return nil
	}

	record := DeadLetter{
		Reason:          reason,
		Error:           errText,
		SourceTopic:     msg.Topic,
		SourcePartition: msg.Partition,
		SourceOffset:    msg.Offset,
		FailedAt:        time.Now().UTC(),
		Payload:         append([]byte(nil), msg.Value...),
	}
	if err := c.dlq.Publish(ctx, record); err != nil {
		metrics.DLQPublishErrorsTotal.Inc()
		slog.Error("не удалось отправить poison-сообщение в DLQ",
			"reason", reason, "topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", err)
		return fmt.Errorf("DLQ publish (%s): %w", reason, err)
	}
	metrics.DLQMessagesTotal.WithLabelValues(reason).Inc()
	slog.Warn("poison-сообщение отправлено в DLQ",
		"reason", reason, "topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset)
	return nil
}

// isDuplicate проверяет event_id по хранилищу дедупликации.
// События без event_id не дедуплицируются — старые продюсеры продолжают работать.
// При ошибке хранилища дедупликация fail-open: событие не считается дублем.
func (c *KafkaConsumer) isDuplicate(ctx context.Context, eventID string) bool {
	if eventID == "" || c.dedup == nil {
		return false
	}
	duplicate, err := c.dedup.Check(ctx, eventID)
	if err != nil {
		metrics.DedupErrorsTotal.Inc()
		slog.Warn("ошибка хранилища дедупликации, пропускаем событие (fail-open)",
			"event_id", eventID, "error", err)
		return false
	}
	if duplicate {
		metrics.DedupCacheHitsTotal.Inc()
	} else {
		metrics.DedupCacheMissesTotal.Inc()
	}
	return duplicate
}

// rememberEvent фиксирует event_id после успешного commit offset.
// Ошибка не останавливает consumer (fail-open): при следующей доставке событие
// будет обработано повторно, что допустимо для at-least-once.
func (c *KafkaConsumer) rememberEvent(ctx context.Context, eventID string) {
	if eventID == "" || c.dedup == nil {
		return
	}
	if err := c.dedup.Remember(ctx, eventID); err != nil {
		metrics.DedupErrorsTotal.Inc()
		slog.Warn("не удалось запомнить event_id после commit (fail-open)",
			"event_id", eventID, "error", err)
	}
}

// validateAndNormalize проверяет обязательные поля события и нормализует их при необходимости.
// Возвращает false, если событие нужно отбросить (например, пустой query).
func (c *KafkaConsumer) validateAndNormalize(event *models.SearchEvent) bool {
	// Пустой запрос не имеет смысла для топа - отбрасываем.
	// Без этого в агрегатор может попасть пустая строка, что сломает сортировку.
	if event.Query == "" {
		metrics.EventsProcessedTotal.WithLabelValues("invalid_query").Inc()
		return false
	}

	now := time.Now()
	// Если timestamp невалидный (например, смежный сервис не проставил его), используем текущее время.
	// Это лучше, чем отбрасывать событие целиком, потому что сам факт поиска важен для топа.
	if event.Timestamp <= 0 {
		event.Timestamp = now.UnixMilli()
	} else if event.Timestamp > now.Add(maxFutureSkew).UnixMilli() {
		// Защита от битых/злонамеренных timestamp из будущего.
		event.Timestamp = now.UnixMilli()
	}

	// Пустой user_id не заменяем синтетическим уникальным ID:
	// иначе анти-бот не видит анонимов, а LRU-кэш забивается уникальными ключами.
	// Анти-бот пропускает события без user_id (см. AntiBot.Allow).
	return true
}

// Stop закрывает reader, DLQ publisher и владеемое хранилище дедупликации.
func (c *KafkaConsumer) Stop() error {
	var errs []error
	if c.reader != nil {
		if err := c.reader.Close(); err != nil {
			errs = append(errs, fmt.Errorf("закрытие kafka reader: %w", err))
		}
	}
	if closer, ok := c.dedup.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("закрытие dedup store: %w", err))
		}
	}
	if closer, ok := c.dlq.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("закрытие DLQ publisher: %w", err))
		}
	}
	return errors.Join(errs...)
}
