package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/GuruProger/trending-topk/internal/config"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/observability"
	"github.com/GuruProger/trending-topk/schemas"
)

const (
	// writeTimeout ограничивает отправку одного батча в Kafka,
	// чтобы демо не зависало при недоступном брокере.
	writeTimeout = 15 * time.Second

	// refillGrace добавляется к интервалу восстановления токена анти-бота:
	// пара с пустой корзиной гарантированно получает ровно один токен
	// к началу второго батча.
	refillGrace = 500 * time.Millisecond
)

func main() {
	if err := run(); err != nil {
		slog.Error("демо-продюсер завершился с ошибкой", "error", err)
		os.Exit(1)
	}
}

// run отправляет демо-события в Kafka и логирует ожидаемый результат.
// Возвращает ошибку при невалидной конфигурации или сбое отправки,
// чтобы main завершился с ненулевым кодом.
func run() (err error) {
	cfg := config.Load()
	slog.SetDefault(observability.NewLogger(cfg.Server.LogLevel, os.Stdout))

	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("некорректная конфигурация: %w", err)
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Kafka.Brokers...),
		Topic:        cfg.Kafka.Topic,
		Balancer:     &kafka.Hash{}, // hash(Message.Key=query): один query всегда в одной партиции
		BatchTimeout: 10 * time.Millisecond,
		BatchSize:    100,
		RequiredAcks: kafka.RequireOne,
	}
	defer func() {
		if closeErr := writer.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("закрытие kafka writer: %w", closeErr))
		}
	}()

	slog.Info("демо-продюсер запущен",
		"brokers", cfg.Kafka.Brokers,
		"topic", cfg.Kafka.Topic,
		"antibot_max_tokens", cfg.Storage.AntiBot.MaxTokens,
		"antibot_refill_interval", cfg.Storage.AntiBot.RefillInterval.String(),
	)

	batches := demoBatches()
	var totalMessages, totalAccepted, totalBlocked int
	for i, batch := range batches {
		if i > 0 {
			wait := cfg.Storage.AntiBot.RefillInterval + refillGrace
			slog.Info("ждём восстановления одного токена анти-бота", "sleep", wait.String())
			time.Sleep(wait)
		}

		for _, s := range batch.scenarios {
			slog.Info("сценарий",
				"name", s.name,
				"user_id", s.userID,
				"events", len(s.queries),
				"queries", s.queries,
				"expected_accepted", s.wantAccepted,
				"expected_blocked_antibot", s.wantBlocked,
			)
		}

		events := batch.events()
		if err := sendBatch(writer, events); err != nil {
			return fmt.Errorf("батч %d: %w", i+1, err)
		}

		accepted, blocked := batch.expected()
		totalMessages += len(events)
		totalAccepted += accepted
		totalBlocked += blocked
		slog.Info("батч отправлен",
			"batch", i+1,
			"messages", len(events),
			"expected_accepted", accepted,
			"expected_blocked_antibot", blocked,
		)
	}

	slog.Info("демо завершено: ожидается 9 accepted и 6 blocked_antibot",
		"messages", totalMessages,
		"expected_accepted", totalAccepted,
		"expected_blocked_antibot", totalBlocked,
		"trending_url", "http://localhost:8080/api/v1/trending?limit=10",
	)
	return nil
}

// scenario — группа событий демо с общим ожидаемым вердиктом анти-бота.
// queries содержит по одному запросу на событие: так сценарий
// «легитимный пользователь с разными запросами» описан явно.
type scenario struct {
	name         string
	userID       string
	queries      []string
	wantAccepted int
	wantBlocked  int
}

// events создаёт события сценария с уникальными event_id.
// Timestamp проставляется в момент отправки, а не в момент планирования.
func (s scenario) events() []models.SearchEvent {
	now := time.Now().UnixMilli()
	events := make([]models.SearchEvent, len(s.queries))
	for i, query := range s.queries {
		events[i] = models.SearchEvent{
			Query:     query,
			Timestamp: now,
			UserID:    s.userID,
			EventID:   newEventID(),
		}
	}
	return events
}

// demoBatch — сообщения, отправляемые одним вызовом WriteMessages.
type demoBatch struct {
	scenarios []scenario
}

// events собирает события всех сценариев батча.
func (b demoBatch) events() []models.SearchEvent {
	var events []models.SearchEvent
	for _, s := range b.scenarios {
		events = append(events, s.events()...)
	}
	return events
}

// expected суммирует ожидаемые вердикты анти-бота по сценариям батча.
func (b demoBatch) expected() (accepted, blocked int) {
	for _, s := range b.scenarios {
		accepted += s.wantAccepted
		blocked += s.wantBlocked
	}
	return accepted, blocked
}

// demoBatches возвращает сценарии демо, сгруппированные в два батча.
//
// Ожидания рассчитаны на анти-бот с настройками по умолчанию
// (ANTIBOT_MAX_TOKENS=3, ANTIBOT_REFILL_INTERVAL=2s):
//
//   - батч 1 (12 сообщений):
//     сценарий 1: bot-user-456 спамит "iphone 17" 5 раз -> 3 accepted, 2 blocked_antibot;
//     сценарий 2: legit-user-789 ищет 4 разных товара -> 4 accepted;
//     сценарий 3: bot-user-456 спамит ещё 3 раза без паузы -> 3 blocked_antibot;
//   - пауза RefillInterval+500ms восстанавливает паре (bot-user-456, "iphone 17") один токен;
//   - батч 2 (3 сообщения):
//     сценарий 4: bot-user-456 повторяет запрос 2 раза -> 1 accepted, 1 blocked_antibot;
//     сценарий 5: another-bot-999 ищет "iphone 17" -> 1 accepted (у пары свой полный бакет).
//
// Итого 15 сообщений: 9 accepted и 6 blocked_antibot.
func demoBatches() []demoBatch {
	return []demoBatch{
		{
			scenarios: []scenario{
				{
					name:         "1: бот накручивает один и тот же запрос",
					userID:       "bot-user-456",
					queries:      repeated("iphone 17", 5),
					wantAccepted: 3,
					wantBlocked:  2,
				},
				{
					name:         "2: легитимный пользователь ищет разные товары",
					userID:       "legit-user-789",
					queries:      []string{"кроссовки nike", "ноутбук asus", "наушники airpods", "кроссовки adidas"},
					wantAccepted: 4,
				},
				{
					name:        "3: бот продолжает спамить без паузы",
					userID:      "bot-user-456",
					queries:     repeated("iphone 17", 3),
					wantBlocked: 3,
				},
			},
		},
		{
			scenarios: []scenario{
				{
					name:         "4: после паузы восстановился один токен",
					userID:       "bot-user-456",
					queries:      repeated("iphone 17", 2),
					wantAccepted: 1,
					wantBlocked:  1,
				},
				{
					name:         "5: другой бот с тем же запросом",
					userID:       "another-bot-999",
					queries:      repeated("iphone 17", 1),
					wantAccepted: 1,
				},
			},
		},
	}
}

// repeated возвращает срез из n одинаковых значений.
func repeated(value string, n int) []string {
	values := make([]string, n)
	for i := range values {
		values[i] = value
	}
	return values
}

// messageWriter — минимальный интерфейс kafka.Writer, достаточный продюсеру.
// Позволяет тестировать отправку батча без реального брокера.
type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

// sendBatch сериализует события и отправляет их одним вызовом WriteMessages
// с ограничением по времени, чтобы батч не завис при недоступной Kafka.
func sendBatch(writer messageWriter, events []models.SearchEvent) error {
	messages := make([]kafka.Message, 0, len(events))
	for _, event := range events {
		data, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("сериализация события %s: %w", event.EventID, err)
		}
		if err := schemas.ValidateSearchEvent(data); err != nil {
			return fmt.Errorf("валидация события %s по схеме %s v%d: %w",
				event.EventID, schemas.SchemaID, schemas.SchemaVersion, err)
		}
		slog.Debug("событие подготовлено",
			"event_id", event.EventID,
			"user_id", event.UserID,
			"query", event.Query,
		)
		messages = append(messages, kafka.Message{Key: []byte(event.Query), Value: data})
	}

	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()

	if err := writer.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("отправка %d сообщений: %w", len(messages), err)
	}
	return nil
}

// newEventID генерирует уникальный идентификатор события evt-<hex>.
func newEventID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("evt-%d", time.Now().UnixNano())
	}
	return "evt-" + hex.EncodeToString(buf[:])
}
