package consumer

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/segmentio/kafka-go"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/storage"
)

// maxFutureSkew — максимально допустимое опережение timestamp события
// относительно часов сервера. Всё, что дальше, клампится к текущему времени:
// иначе одно «событие из будущего» сдвигает окно и ломает скользящую агрегацию
// (или вешает Add на миллионах итераций).
const maxFutureSkew = 60 * time.Second

// defaultDedupCacheSize — размер LRU-кэша event_id по умолчанию.
const defaultDedupCacheSize = 100000

// messageReader абстрагирует чтение из Kafka, чтобы цикл consumer'а
// можно было тестировать без реального брокера.
type messageReader interface {
	ReadMessage(ctx context.Context) (kafka.Message, error)
	Close() error
}

type KafkaConsumer struct {
	reader  messageReader
	storage storage.TrendingStorage

	// dedup хранит последние обработанные event_id.
	// nil означает, что дедупликация отключена (например, в unit-тестах без конструктора).
	dedup *lru.Cache[string, struct{}]
}

// Option настраивает KafkaConsumer.
type Option func(*KafkaConsumer)

// WithDedupCacheSize задает размер LRU-кэша для дедупликации event_id.
// Нулевое или отрицательное значение сбрасывается к значению по умолчанию.
func WithDedupCacheSize(size int) Option {
	return func(c *KafkaConsumer) {
		if size <= 0 {
			size = defaultDedupCacheSize
		}
		cache, err := lru.New[string, struct{}](size)
		if err == nil {
			c.dedup = cache
			metrics.DedupCacheSize.Set(float64(cache.Len()))
		}
	}
}

// NewKafkaConsumer создает consumer.
// startOffset задает, откуда читать при отсутствии сохраненного offset у группы:
// kafka.FirstOffset (-2) — с начала топика, kafka.LastOffset (-1) — только новые сообщения.
func NewKafkaConsumer(brokers []string, topic, groupID string, startOffset int64, store storage.TrendingStorage, opts ...Option) *KafkaConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		GroupID:     groupID,
		Topic:       topic,
		StartOffset: startOffset,
		MinBytes:    1e3,             // Минимальный размер батча (1KB)
		MaxBytes:    10e6,            // Максимальный размер батча (10MB)
		MaxWait:     1 * time.Second, // Максимальное время ожидания батча
	})
	c := &KafkaConsumer{
		reader:  reader,
		storage: store,
	}
	WithDedupCacheSize(defaultDedupCacheSize)(c)
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Start запускает чтение сообщений в бесконечном цикле.
// Блокирует выполнение до вызова Stop или отмены контекста.
func (c *KafkaConsumer) Start(ctx context.Context) error {
	slog.Info("kafka consumer запущен")
	for {
		msg, err := c.reader.ReadMessage(ctx)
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

		c.handleMessage(msg.Value)
	}
}

// handleMessage обрабатывает value одного Kafka-сообщения.
// Вынесено из Start, чтобы тестировать все статусы обработки без брокера.
func (c *KafkaConsumer) handleMessage(value []byte) {
	var event models.SearchEvent
	if err := json.Unmarshal(value, &event); err != nil {
		slog.Warn("ошибка десериализации сообщения", "error", err)
		// Считаем битые сообщения отдельно, чтобы замечать проблемы со смежным сервисом
		metrics.EventsProcessedTotal.WithLabelValues("invalid_json").Inc()
		return
	}

	// Валидируем и нормализуем событие перед обработкой.
	// Делаем это до замера лага, чтобы не искажать метрику невалидными данными.
	if !c.validateAndNormalize(&event) {
		return
	}

	// Дедупликация повторной доставки из Kafka (at-least-once).
	if c.isDuplicate(event.EventID) {
		metrics.EventsProcessedTotal.WithLabelValues("duplicate").Inc()
		return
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
}

// isDuplicate проверяет event_id по LRU-кэшу.
// События без event_id не дедуплицируются — старые продюсеры продолжают работать.
func (c *KafkaConsumer) isDuplicate(eventID string) bool {
	if eventID == "" || c.dedup == nil {
		return false
	}
	duplicate, _ := c.dedup.ContainsOrAdd(eventID, struct{}{})
	if duplicate {
		metrics.DedupCacheHitsTotal.Inc()
	} else {
		metrics.DedupCacheMissesTotal.Inc()
	}
	metrics.DedupCacheSize.Set(float64(c.dedup.Len()))
	return duplicate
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

// Stop закрывает соединение с Kafka.
func (c *KafkaConsumer) Stop() error {
	return c.reader.Close()
}
