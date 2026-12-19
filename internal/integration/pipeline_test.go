//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/consumer"
	"github.com/GuruProger/trending-topk/internal/models"
)

const (
	// healthTimeout — сколько ждём, пока API и consumer поднимутся в compose.
	healthTimeout = 60 * time.Second
	// trendingTimeout — сколько ждём появления отправленного query в топе.
	trendingTimeout = 30 * time.Second
	// duplicateTimeout — сколько ждём прироста counter'а дублей event_id.
	duplicateTimeout = 15 * time.Second
	// writeTimeout — таймаут отправки батча событий в Kafka.
	writeTimeout = 15 * time.Second
	// pollInterval — интервал опроса health/метрик/API.
	pollInterval = 250 * time.Millisecond

	// duplicateCounterPrefix — точный префикс строки counter'а в /metrics.
	duplicateCounterPrefix = `trending_events_processed_total{status="duplicate"}`
	// dlqInvalidJSONMetric — counter poison-сообщений invalid_json в /metrics.
	dlqInvalidJSONMetric = `trending_dlq_messages_total{reason="invalid_json"}`
)

// TestKafkaToAPIPipeline проверяет весь путь события: Kafka → consumer → storage → HTTP API.
// Тест предполагает запущенный Docker Compose стек (см. docker-compose.yml).
func TestKafkaToAPIPipeline(t *testing.T) {
	baseURL := apiBaseURL()
	brokers := kafkaBrokers()
	topic := envOr("KAFKA_TOPIC", "search_events")
	dlqTopic := envOr("KAFKA_DLQ_TOPIC", "search_events_dlq")

	// Короткий таймаут: при недоступном стеке хотим быстро переходить к следующей попытке.
	client := &http.Client{Timeout: 2 * time.Second}

	// 1. Дожидаемся готовности API: без него дальше проверять нечего.
	waitForHealth(t, client, baseURL)
	t.Logf("API доступен: GET %s/health отвечает 200", baseURL)

	// 2. Запоминаем текущее значение counter'а дублей: важен прирост, а не абсолют.
	duplicateBefore, err := metricsCounter(client, baseURL, duplicateCounterPrefix)
	require.NoError(t, err, "не удалось прочитать counter duplicate из /metrics")
	dlqBefore, err := metricsCounter(client, baseURL, dlqInvalidJSONMetric)
	require.NoError(t, err, "не удалось прочитать counter DLQ invalid_json из /metrics")

	runID := strconv.FormatInt(time.Now().UnixNano(), 10)
	uniqueQuery := "integration-e2e-" + runID
	timestamp := time.Now().UnixMilli()

	// 5 событий с уникальным query от разных пользователей, чтобы анти-бот
	// не заблокировал их (лимит токенов действует на пару user_id+query).
	// Шестое сообщение — точная копия первого: consumer должен отбросить его
	// по event_id и инкрементировать counter duplicate.
	events := make([]models.SearchEvent, 0, 6)
	for i := 1; i <= 5; i++ {
		events = append(events, models.SearchEvent{
			Query:     uniqueQuery,
			Timestamp: timestamp,
			UserID:    fmt.Sprintf("it-user-%d-%s", i, runID),
			EventID:   fmt.Sprintf("it-%s-%d", runID, i),
		})
	}
	firstEvent := events[0]
	events = append(events, firstEvent)

	messages := make([]kafka.Message, 0, len(events)+1)
	for _, event := range events {
		payload, err := json.Marshal(event)
		require.NoError(t, err, "сериализация события")
		messages = append(messages, kafka.Message{Key: []byte(event.Query), Value: payload})
	}
	poisonPayload := []byte(`{"query":"broken-` + runID)
	messages = append(messages, kafka.Message{Key: []byte("poison"), Value: poisonPayload})

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		BatchTimeout: 10 * time.Millisecond,
		BatchSize:    100,
		RequiredAcks: kafka.RequireOne,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			t.Errorf("закрытие Kafka writer: %v", err)
		}
	}()

	writeCtx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	require.NoError(t, writer.WriteMessages(writeCtx, messages...),
		"не удалось отправить события в Kafka (brokers=%v, topic=%q)", brokers, topic)
	t.Logf("отправлено %d событий в topic %q: query=%q, 5 уникальных event_id + 1 дубль + 1 poison",
		len(messages), topic, uniqueQuery)

	// 3. Ждём появления query в топе — это подтверждает весь путь до HTTP API.
	waitForQuery(t, client, baseURL, uniqueQuery)
	t.Logf("query %q появился в GET %s/api/v1/trending?limit=100", uniqueQuery, baseURL)

	// 4. Дубль event_id должен увеличить counter duplicate — consumer применил дедупликацию.
	duplicateAfter := waitForCounterIncrease(t, client, baseURL, duplicateCounterPrefix, duplicateBefore)
	t.Logf("проверено: counter duplicate вырос с %.0f до %.0f (повторный event_id отброшен)",
		duplicateBefore, duplicateAfter)

	// 5. Poison-сообщение должно попасть в DLQ topic и увеличить метрику.
	dlqAfter := waitForCounterIncrease(t, client, baseURL, dlqInvalidJSONMetric, dlqBefore)
	t.Logf("проверено: counter DLQ invalid_json вырос с %.0f до %.0f", dlqBefore, dlqAfter)

	record := waitForDLQRecord(t, brokers, dlqTopic, runID)
	require.Equal(t, "invalid_json", record.Reason)
	require.Equal(t, topic, record.SourceTopic)
	require.Equal(t, poisonPayload, record.Payload)
	t.Logf("проверено: DLQ-запись для offset %d содержит исходный payload", record.SourceOffset)
}

// waitForDLQRecord читает DLQ topic отдельной consumer group и ждёт запись,
// относящуюся к текущему integration-прогону.
func waitForDLQRecord(t *testing.T, brokers []string, dlqTopic, runID string) consumer.DeadLetter {
	t.Helper()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       dlqTopic,
		GroupID:     "integration-dlq-" + runID,
		StartOffset: kafka.FirstOffset,
		MaxWait:     500 * time.Millisecond,
	})
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("закрытие DLQ reader: %v", err)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("не дождались DLQ-записи для %q в topic %q: %v", runID, dlqTopic, err)
		}
		var record consumer.DeadLetter
		if err := json.Unmarshal(msg.Value, &record); err != nil {
			continue
		}
		if strings.Contains(string(record.Payload), runID) {
			return record
		}
	}
}

// envOr читает переменную окружения или возвращает fallback.
func envOr(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists && value != "" {
		return value
	}
	return fallback
}

// apiBaseURL возвращает адрес API без завершающего слеша.
func apiBaseURL() string {
	return strings.TrimRight(envOr("API_URL", "http://localhost:8080"), "/")
}

// kafkaBrokers разбирает KAFKA_BROKERS: список через запятую, пробелы обрезаются.
func kafkaBrokers() []string {
	raw := envOr("KAFKA_BROKERS", "localhost:9092")
	parts := strings.Split(raw, ",")
	brokers := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			brokers = append(brokers, part)
		}
	}
	if len(brokers) == 0 {
		return []string{"localhost:9092"}
	}
	return brokers
}

// httpGet выполняет GET и возвращает статус и тело ответа.
func httpGet(client *http.Client, url string) (int, []byte, error) {
	resp, err := client.Get(url)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("чтение тела ответа: %w", err)
	}
	return resp.StatusCode, body, nil
}

// waitForHealth опрашивает /health, пока API не ответит 200, либо не истечёт healthTimeout.
func waitForHealth(t *testing.T, client *http.Client, baseURL string) {
	t.Helper()

	deadline := time.Now().Add(healthTimeout)
	var lastErr error
	for {
		status, _, err := httpGet(client, baseURL+"/health")
		if err == nil {
			if status == http.StatusOK {
				return
			}
			lastErr = fmt.Errorf("GET /health вернул статус %d", status)
		} else {
			lastErr = err
		}

		if time.Now().After(deadline) {
			t.Fatalf("API не стал доступен за %s: последняя ошибка: %v", healthTimeout, lastErr)
		}
		time.Sleep(pollInterval)
	}
}

// trendingResponse — тело ответа GET /api/v1/trending.
type trendingResponse struct {
	Queries []string `json:"queries"`
	Count   int      `json:"count"`
}

// waitForQuery опрашивает топ, пока query не появится в списке, либо не истечёт trendingTimeout.
func waitForQuery(t *testing.T, client *http.Client, baseURL, query string) {
	t.Helper()

	deadline := time.Now().Add(trendingTimeout)
	var (
		lastBody string
		lastErr  error
	)
	for {
		status, body, err := httpGet(client, baseURL+"/api/v1/trending?limit=100")
		switch {
		case err != nil:
			lastErr = err
		case status != http.StatusOK:
			lastBody = string(body)
			lastErr = fmt.Errorf("GET /api/v1/trending вернул статус %d", status)
		default:
			lastBody = string(body)
			var resp trendingResponse
			if err := json.Unmarshal(body, &resp); err != nil {
				lastErr = fmt.Errorf("декодирование JSON ответа: %w", err)
				break
			}
			lastErr = nil
			for _, q := range resp.Queries {
				if q == query {
					return
				}
			}
		}

		if time.Now().After(deadline) {
			t.Fatalf("query %q не появился в топе за %s; последний ответ: %s; последняя ошибка: %v",
				query, trendingTimeout, lastBody, lastErr)
		}
		time.Sleep(pollInterval)
	}
}

// metricsCounter читает значение counter'а из текстового экспорта /metrics.
// prefix должен содержать полный набор лейблов, например
// `trending_events_processed_total{status="duplicate"}`.
// Отсутствие метрики трактуется как 0.
func metricsCounter(client *http.Client, baseURL, prefix string) (float64, error) {
	status, body, err := httpGet(client, baseURL+"/metrics")
	if err != nil {
		return 0, fmt.Errorf("GET /metrics: %w", err)
	}
	if status != http.StatusOK {
		return 0, fmt.Errorf("GET /metrics вернул статус %d", status)
	}

	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		rest, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		// Префикс должен совпасть целиком: после него идёт пробел и значение,
		// иначе это другая серия с дополнительными лейблами.
		if rest != "" && rest[0] != ' ' {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		value, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return 0, fmt.Errorf("некорректное значение counter'а %q: %w", line, err)
		}
		return value, nil
	}

	return 0, nil
}

// waitForCounterIncrease опрашивает /metrics, пока counter не вырастет минимум на 1.
func waitForCounterIncrease(t *testing.T, client *http.Client, baseURL, prefix string, before float64) float64 {
	t.Helper()

	deadline := time.Now().Add(duplicateTimeout)
	var (
		lastValue float64
		lastErr   error
	)
	for {
		value, err := metricsCounter(client, baseURL, prefix)
		if err == nil {
			lastValue = value
			if value >= before+1 {
				return value
			}
		} else {
			lastErr = err
		}

		if time.Now().After(deadline) {
			t.Fatalf("counter %s не вырос за %s: было %.0f, стало %.0f; последняя ошибка: %v",
				prefix, duplicateTimeout, before, lastValue, lastErr)
		}
		time.Sleep(pollInterval)
	}
}
