//go:build integration

package integration

// E2E-тест прогрева окна из per-replica снапшота в Redis: требует Docker-доступ
// для перезапуска контейнера SNAPSHOT_CONTAINER. Пропускается, если не заданы
// SNAPSHOT_URL или SNAPSHOT_CONTAINER. Ожидает включённые снапшоты
// (REDIS_URL и STORAGE_SNAPSHOT_INTERVAL > 0 в запущенном стеке).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/models"
)

const (
	snapshotSavedPrefix      = `trending_window_snapshot_total{result="saved"}`
	snapshotRestoredPrefix   = `trending_window_snapshot_total{result="restored"}`
	snapshotRestoredQueries  = `trending_window_snapshot_restored_queries`
	snapshotSavedTimeout     = 35 * time.Second
	snapshotRestoreTimeout   = 30 * time.Second
	snapshotRestartTimeout   = 30 * time.Second
	snapshotContainerTimeout = 20 * time.Second
	snapshotEventsPerQuery   = 20
)

func TestWindowSnapshotWarmup(t *testing.T) {
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("SNAPSHOT_URL")), "/")
	if baseURL == "" {
		t.Skip("SNAPSHOT_URL не задан: тест прогрева окна из снапшота пропущен")
	}
	container := strings.TrimSpace(os.Getenv("SNAPSHOT_CONTAINER"))
	if container == "" {
		t.Skip("SNAPSHOT_CONTAINER не задан: тест прогрева окна из снапшота пропущен")
	}

	brokers := kafkaBrokers()
	topic := envOr("KAFKA_TOPIC", "search_events")
	client := &http.Client{Timeout: 3 * time.Second}

	waitForHealth(t, client, baseURL)
	waitForChaosStatus(t, client, baseURL+"/ready", http.StatusOK, healthTimeout, "ready")
	t.Logf("API %s готов: /health и /ready отвечают 200", baseURL)

	// 1. Отправляем достаточно событий для уникального query, чтобы он попал в top-100
	// даже на фоне трафика предыдущих integration-шагов.
	runID := strconv.FormatInt(time.Now().UnixNano(), 10)
	query := "snapshot-e2e-" + runID
	timestamp := time.Now().UnixMilli()
	messages := make([]kafka.Message, 0, snapshotEventsPerQuery)
	for i := 0; i < snapshotEventsPerQuery; i++ {
		event := models.SearchEvent{
			EventID:   fmt.Sprintf("snapshot-%s-%d", runID, i),
			Query:     query,
			Timestamp: timestamp,
			UserID:    fmt.Sprintf("snapshot-user-%s-%d", runID, i),
		}
		payload, err := json.Marshal(event)
		require.NoError(t, err, "сериализация события")
		messages = append(messages, kafka.Message{Key: []byte(query), Value: payload})
	}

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
	writeCtx, cancelWrite := context.WithTimeout(context.Background(), writeTimeout)
	require.NoError(t, writer.WriteMessages(writeCtx, messages...),
		"не удалось отправить события в Kafka (brokers=%v, topic=%q)", brokers, topic)
	cancelWrite()
	t.Logf("отправлено %d событий для query %q", len(messages), query)

	// 2. Убеждаемся, что события дошли до API, а затем ждём периодический снапшот,
	// снятый уже после появления query в окне.
	waitForQuery(t, client, baseURL, query)
	savedBefore, err := metricsCounter(client, baseURL, snapshotSavedPrefix)
	require.NoError(t, err, "не удалось прочитать trending_window_snapshot_total{result=\"saved\"}")
	savedAfter := waitForSnapshotCount(t, client, baseURL, snapshotSavedPrefix, savedBefore+1, snapshotSavedTimeout)
	t.Logf("окно сохранено в снапшот после появления query: saved %.0f→%.0f", savedBefore, savedAfter)

	// 3. Регистрируем best-effort возврат контейнера в строй до перезапуска.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), snapshotContainerTimeout)
		defer cancel()
		out, err := exec.CommandContext(ctx, "docker", "start", container).CombinedOutput()
		if err != nil {
			t.Logf("не удалось вернуть контейнер %s через docker start: %v; вывод: %s",
				container, err, strings.TrimSpace(string(out)))
			return
		}
		t.Logf("контейнер %s запущен после теста: %s", container, strings.TrimSpace(string(out)))
	})

	// 4. Graceful restart контейнера: при остановке сохраняется финальный снапшот,
	// при старте окно должно восстановиться до запуска consumer'а.
	restartCtx, cancelRestart := context.WithTimeout(context.Background(), snapshotRestartTimeout)
	out, err := exec.CommandContext(restartCtx, "docker", "restart", "-t", "10", container).CombinedOutput()
	cancelRestart()
	require.NoError(t, err, "docker restart %s не удался: %v; вывод: %s",
		container, err, strings.TrimSpace(string(out)))
	t.Logf("контейнер %s перезапущен: %s", container, strings.TrimSpace(string(out)))

	// 5. После рестарта метрики процесса обнуляются: restored=1 и restored_queries>0
	// означают, что окно загружено из Redis до начала обслуживания.
	waitForHealth(t, client, baseURL)
	waitForChaosStatus(t, client, baseURL+"/ready", http.StatusOK, healthTimeout, "ready")
	restored := waitForSnapshotCount(t, client, baseURL, snapshotRestoredPrefix, 1, snapshotRestoreTimeout)
	restoredQueries, err := metricsCounter(client, baseURL, snapshotRestoredQueries)
	require.NoError(t, err, "не удалось прочитать trending_window_snapshot_restored_queries")
	assert.GreaterOrEqual(t, restoredQueries, 1.0, "после рестарта из снапшота должны восстановиться query")

	// 6. Query из снапшота должен сразу отдаваться API без нового потока событий.
	waitForQuery(t, client, baseURL, query)
	t.Logf("окно прогрето из снапшота: restored=%.0f, restored_queries=%.0f, query %q присутствует в топе",
		restored, restoredQueries, query)
}

func waitForSnapshotCount(t *testing.T, client *http.Client, baseURL, prefix string, minValue float64, timeout time.Duration) float64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var (
		lastValue float64
		lastErr   error
	)
	for {
		value, err := metricsCounter(client, baseURL, prefix)
		if err == nil {
			lastValue = value
			if value >= minValue {
				return value
			}
			lastErr = fmt.Errorf("значение %.0f меньше ожидаемого %.0f", value, minValue)
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("метрика %s не достигла %.0f за %s: последнее значение %.0f, ошибка: %v",
				prefix, minValue, timeout, lastValue, lastErr)
		}
		time.Sleep(pollInterval)
	}
}
