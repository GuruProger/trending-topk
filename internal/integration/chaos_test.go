//go:build integration

package integration

// Chaos-тест деградации кластера: требует Docker-доступ для остановки/запуска
// контейнера CHAOS_STOP_CONTAINER. Пропускается, если не заданы CHAOS_SURVIVOR_URL
// или CHAOS_STOP_CONTAINER. Если задан KAFKA_BROKERS, во время сбоя в Kafka идёт
// фоновый поток событий; недоступность брокера не валит тест (ошибки только логируются).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"sort"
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
	chaosDockerStopTimeout  = 20 * time.Second
	chaosDockerStartTimeout = 15 * time.Second
	chaosMetricsWaitTimeout = 5 * time.Second
	chaosHealthyPeerTimeout = 10 * time.Second
)

type chaosTrendingResponse struct {
	Queries []string `json:"queries"`
	Count   int      `json:"count"`
	Partial bool     `json:"partial"`
}

type chaosMergeMetrics struct {
	peerUp        map[string]float64
	partial       float64
	requestErrors float64
}

type chaosPromSample struct {
	name   string
	labels map[string]string
	value  float64
}

func TestReplicaStopDegradesGracefully(t *testing.T) {
	survivor := strings.TrimRight(strings.TrimSpace(os.Getenv("CHAOS_SURVIVOR_URL")), "/")
	if survivor == "" {
		t.Skip("CHAOS_SURVIVOR_URL не задан: chaos-тест остановки реплики пропущен")
	}
	container := strings.TrimSpace(os.Getenv("CHAOS_STOP_CONTAINER"))
	if container == "" {
		t.Skip("CHAOS_STOP_CONTAINER не задан: chaos-тест остановки реплики пропущен")
	}

	chaosTimeout := 20 * time.Second
	if raw := strings.TrimSpace(os.Getenv("CHAOS_TIMEOUT")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			t.Fatalf("некорректный CHAOS_TIMEOUT %q: %v", raw, err)
		}
		if parsed <= 0 {
			t.Fatalf("CHAOS_TIMEOUT должен быть положительным: %s", parsed)
		}
		chaosTimeout = parsed
	}

	// 1. Короткий таймаут клиента, ждём health и ready survivor-реплики.
	client := &http.Client{Timeout: 3 * time.Second}
	waitForHealth(t, client, survivor)
	waitForChaosStatus(t, client, survivor+"/ready", http.StatusOK, healthTimeout, "ready")
	t.Logf("survivor %s готов: /health и /ready отвечают 200", survivor)

	// Прогревочный запрос нужен, чтобы Merger выставил trending_merge_peer_up.
	if status, body, err := httpGet(client, survivor+"/api/v1/trending?limit=10"); err != nil {
		t.Logf("прогревочный GET /api/v1/trending: ошибка %v (продолжаем)", err)
	} else if status != http.StatusOK {
		t.Logf("прогревочный GET /api/v1/trending: статус %d: %s", status, strings.TrimSpace(string(body)))
	}

	// 2. Дожидаемся, пока хотя бы один пир будет отмечен как живой.
	baseline, _ := waitForChaosHealthyPeer(t, client, survivor, chaosHealthyPeerTimeout)
	t.Logf("baseline метрик: peer_up=%v partial=%.0f request_errors=%.0f",
		baseline.peerUp, baseline.partial, baseline.requestErrors)

	runID := strconv.FormatInt(time.Now().UnixNano(), 10)

	// 3. Опциональный фоновый поток событий в Kafka на время сбоя.
	if rawBrokers := strings.TrimSpace(os.Getenv("KAFKA_BROKERS")); rawBrokers != "" {
		brokers := kafkaBrokers()
		topic := envOr("KAFKA_TOPIC", "search_events")
		stopStream := startChaosEventStream(brokers, topic, runID)
		defer stopStream(t)
		t.Logf("запущен chaos-поток событий в Kafka: brokers=%v topic=%q runID=%s", brokers, topic, runID)
	} else {
		t.Logf("KAFKA_BROKERS не задан: chaos-поток событий не запускается")
	}

	// 4. Возврат контейнера в строй — best effort, чтобы не ломать окружение.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), chaosDockerStartTimeout)
		defer cancel()
		out, err := exec.CommandContext(ctx, "docker", "start", container).CombinedOutput()
		if err != nil {
			t.Logf("не удалось вернуть контейнер %s через docker start: %v; вывод: %s",
				container, err, strings.TrimSpace(string(out)))
			return
		}
		t.Logf("контейнер %s снова запущен: %s", container, strings.TrimSpace(string(out)))
	})

	// 5. Останавливаем контейнер пира.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), chaosDockerStopTimeout)
	out, err := exec.CommandContext(stopCtx, "docker", "stop", container).CombinedOutput()
	stopCancel()
	require.NoError(t, err, "docker stop %s не удался: %v; вывод: %s",
		container, err, strings.TrimSpace(string(out)))
	t.Logf("контейнер %s остановлен: %s", container, strings.TrimSpace(string(out)))

	// 6. Survivor обязан вернуть 200 с partial=true в пределах CHAOS_TIMEOUT.
	partialResp := waitForChaosPartial(t, client, survivor, chaosTimeout)
	t.Logf("survivor вернул partial=true: queries=%d count=%d", len(partialResp.Queries), partialResp.Count)

	// Сам survivor остаётся здоровым, а API продолжает отдавать валидный JSON.
	healthStatus, healthBody, err := httpGet(client, survivor+"/health")
	require.NoError(t, err, "GET /health после остановки пира")
	require.Equal(t, http.StatusOK, healthStatus, "survivor /health должен оставаться 200: %s", strings.TrimSpace(string(healthBody)))

	readyStatus, readyBody, err := httpGet(client, survivor+"/ready")
	require.NoError(t, err, "GET /ready после остановки пира")
	require.Equal(t, http.StatusOK, readyStatus, "survivor /ready должен оставаться 200: %s", strings.TrimSpace(string(readyBody)))

	secondStatus, secondBody, err := httpGet(client, survivor+"/api/v1/trending?limit=10")
	require.NoError(t, err, "повторный GET /api/v1/trending после остановки пира")
	require.Equal(t, http.StatusOK, secondStatus, "повторный /api/v1/trending должен вернуть 200: %s", strings.TrimSpace(string(secondBody)))
	var secondResp chaosTrendingResponse
	require.NoError(t, json.Unmarshal(secondBody, &secondResp), "повторный /api/v1/trending должен вернуть валидный JSON: %s", strings.TrimSpace(string(secondBody)))
	assert.Equal(t, len(secondResp.Queries), secondResp.Count, "count должен соответствовать числу queries")

	// 7. Метрики должны отразить деградацию пира.
	after, _ := waitForChaosDegradedMetrics(t, client, survivor, baseline, chaosMetricsWaitTimeout)
	assert.True(t, chaosHasPeerValue(after.peerUp, 0), "ожидается trending_merge_peer_up=0 хотя бы у одного пира: %v", after.peerUp)
	assert.Greater(t, after.partial, baseline.partial, "trending_merge_partial_results_total должен вырасти")
	assert.Greater(t, after.requestErrors, baseline.requestErrors, "trending_merge_requests_total{status=\"error\"} должен вырасти")

	// 8. Хотя бы один пир был up=1 до остановки и стал up=0 после.
	degradedPeers := chaosDegradedPeers(baseline.peerUp, after.peerUp)
	require.NotEmpty(t, degradedPeers, "ожидается пир с peer_up 1→0: baseline=%v after=%v", baseline.peerUp, after.peerUp)
	t.Logf("деградация отражена в метриках: peers %v перешли 1→0; partial %.0f→%.0f; request_errors %.0f→%.0f",
		degradedPeers, baseline.partial, after.partial, baseline.requestErrors, after.requestErrors)
}

func waitForChaosStatus(t *testing.T, client *http.Client, url string, wantStatus int, timeout time.Duration, name string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var (
		lastStatus int
		lastBody   string
		lastErr    error
	)
	for {
		status, body, err := httpGet(client, url)
		if err == nil {
			lastStatus = status
			lastBody = string(body)
			if status == wantStatus {
				return
			}
			lastErr = fmt.Errorf("статус %d", status)
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s (%s) не вернул %d за %s: последний статус=%d, тело=%s, ошибка=%v",
				url, name, wantStatus, timeout, lastStatus, strings.TrimSpace(lastBody), lastErr)
		}
		time.Sleep(pollInterval)
	}
}

func waitForChaosHealthyPeer(t *testing.T, client *http.Client, baseURL string, timeout time.Duration) (chaosMergeMetrics, string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var (
		lastErr error
		lastRaw string
	)
	for {
		metrics, raw, err := fetchChaosMergeMetrics(client, baseURL)
		if err == nil {
			lastRaw = raw
			if chaosHasPeerValue(metrics.peerUp, 1) {
				return metrics, raw
			}
			lastErr = fmt.Errorf("нет trending_merge_peer_up=1; peer_up=%v", metrics.peerUp)
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("не дождались здорового пира (trending_merge_peer_up=1) за %s: %v; метрики:\n%s",
				timeout, lastErr, chaosMetricsSnippet(lastRaw))
		}
		time.Sleep(pollInterval)
	}
}

func waitForChaosPartial(t *testing.T, client *http.Client, baseURL string, timeout time.Duration) chaosTrendingResponse {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var (
		lastStatus int
		lastBody   string
		lastErr    error
	)
	for {
		status, body, err := httpGet(client, baseURL+"/api/v1/trending?limit=10")
		if err != nil {
			lastErr = err
		} else {
			lastStatus = status
			lastBody = string(body)
			if status != http.StatusOK {
				lastErr = fmt.Errorf("статус %d", status)
			} else {
				var resp chaosTrendingResponse
				if decodeErr := json.Unmarshal(body, &resp); decodeErr != nil {
					lastErr = fmt.Errorf("декодирование JSON: %w", decodeErr)
				} else if !resp.Partial {
					lastErr = fmt.Errorf("partial=false")
				} else {
					return resp
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("survivor не вернул partial=true за %s: последний статус=%d, тело=%s, ошибка=%v",
				timeout, lastStatus, lastBody, lastErr)
		}
		time.Sleep(pollInterval)
	}
}

func waitForChaosDegradedMetrics(t *testing.T, client *http.Client, baseURL string, baseline chaosMergeMetrics, timeout time.Duration) (chaosMergeMetrics, string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var (
		lastErr error
		lastRaw string
	)
	for {
		metrics, raw, err := fetchChaosMergeMetrics(client, baseURL)
		if err == nil {
			lastRaw = raw
			if chaosHasPeerValue(metrics.peerUp, 0) &&
				metrics.partial > baseline.partial &&
				metrics.requestErrors > baseline.requestErrors &&
				len(chaosDegradedPeers(baseline.peerUp, metrics.peerUp)) > 0 {
				return metrics, raw
			}
			lastErr = fmt.Errorf("условия деградации ещё не выполнены: peer_up=%v (baseline %v), partial=%.0f (baseline %.0f), request_errors=%.0f (baseline %.0f)",
				metrics.peerUp, baseline.peerUp, metrics.partial, baseline.partial, metrics.requestErrors, baseline.requestErrors)
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("метрики не отразили деградацию за %s: %v; последние метрики:\n%s",
				timeout, lastErr, chaosMetricsSnippet(lastRaw))
		}
		time.Sleep(pollInterval)
	}
}

func fetchChaosMergeMetrics(client *http.Client, baseURL string) (chaosMergeMetrics, string, error) {
	status, body, err := httpGet(client, baseURL+"/metrics")
	if err != nil {
		return chaosMergeMetrics{}, "", fmt.Errorf("GET /metrics: %w", err)
	}
	if status != http.StatusOK {
		return chaosMergeMetrics{}, string(body), fmt.Errorf("GET /metrics вернул статус %d", status)
	}
	samples, err := parseChaosPrometheus(string(body))
	if err != nil {
		return chaosMergeMetrics{}, string(body), err
	}
	metrics := chaosMergeMetrics{peerUp: make(map[string]float64)}
	for _, sample := range samples {
		switch sample.name {
		case "trending_merge_peer_up":
			if peer := sample.labels["peer"]; peer != "" {
				metrics.peerUp[peer] = sample.value
			}
		case "trending_merge_partial_results_total":
			metrics.partial += sample.value
		case "trending_merge_requests_total":
			if sample.labels["status"] == "error" {
				metrics.requestErrors += sample.value
			}
		}
	}
	return metrics, string(body), nil
}

func parseChaosPrometheus(text string) ([]chaosPromSample, error) {
	samples := make([]chaosPromSample, 0)
	for lineNo, rawLine := range strings.Split(text, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		series, rest, ok := splitChaosMetricLine(line)
		if !ok {
			return nil, fmt.Errorf("строка %d: не удалось разобрать метрику %q", lineNo+1, line)
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return nil, fmt.Errorf("строка %d: отсутствует значение метрики %q", lineNo+1, line)
		}
		value, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return nil, fmt.Errorf("строка %d: некорректное значение метрики %q: %w", lineNo+1, line, err)
		}
		name, labels := parseChaosMetricSeries(series)
		samples = append(samples, chaosPromSample{name: name, labels: labels, value: value})
	}
	return samples, nil
}

func splitChaosMetricLine(line string) (string, string, bool) {
	inQuotes := false
	escaped := false
	braceDepth := 0
	for i := 0; i < len(line); i++ {
		c := line[i]
		if escaped {
			escaped = false
			continue
		}
		if inQuotes && c == '\\' {
			escaped = true
			continue
		}
		switch c {
		case '"':
			if braceDepth > 0 {
				inQuotes = !inQuotes
			}
		case '{':
			if !inQuotes {
				braceDepth++
			}
		case '}':
			if !inQuotes && braceDepth > 0 {
				braceDepth--
			}
		default:
			if !inQuotes && braceDepth == 0 && (c == ' ' || c == '\t') {
				return line[:i], strings.TrimSpace(line[i:]), true
			}
		}
	}
	return "", "", false
}

func parseChaosMetricSeries(series string) (string, map[string]string) {
	labels := make(map[string]string)
	idx := strings.IndexByte(series, '{')
	if idx < 0 || !strings.HasSuffix(series, "}") {
		return strings.TrimSpace(series), labels
	}
	name := strings.TrimSpace(series[:idx])
	labels = parseChaosLabels(series[idx+1 : len(series)-1])
	return name, labels
}

func parseChaosLabels(raw string) map[string]string {
	labels := make(map[string]string)
	i := 0
	for i < len(raw) {
		for i < len(raw) && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == ',') {
			i++
		}
		if i >= len(raw) {
			break
		}
		keyStart := i
		for i < len(raw) && raw[i] != '=' && raw[i] != ' ' && raw[i] != '\t' {
			i++
		}
		key := strings.TrimSpace(raw[keyStart:i])
		for i < len(raw) && (raw[i] == ' ' || raw[i] == '\t') {
			i++
		}
		if i >= len(raw) || raw[i] != '=' {
			break
		}
		i++
		for i < len(raw) && (raw[i] == ' ' || raw[i] == '\t') {
			i++
		}
		if i >= len(raw) || raw[i] != '"' {
			break
		}
		i++
		var value strings.Builder
		for i < len(raw) {
			c := raw[i]
			if c == '\\' && i+1 < len(raw) {
				i++
				switch raw[i] {
				case 'n':
					value.WriteByte('\n')
				case 'r':
					value.WriteByte('\r')
				case 't':
					value.WriteByte('\t')
				case '"':
					value.WriteByte('"')
				case '\\':
					value.WriteByte('\\')
				default:
					value.WriteByte(raw[i])
				}
				i++
				continue
			}
			if c == '"' {
				i++
				break
			}
			value.WriteByte(c)
			i++
		}
		if key != "" {
			labels[key] = value.String()
		}
	}
	return labels
}

func chaosHasPeerValue(peerUp map[string]float64, want float64) bool {
	for _, value := range peerUp {
		if value == want {
			return true
		}
	}
	return false
}

func chaosDegradedPeers(before, after map[string]float64) []string {
	degraded := make([]string, 0)
	for peer, beforeValue := range before {
		if beforeValue != 1 {
			continue
		}
		if afterValue, ok := after[peer]; ok && afterValue == 0 {
			degraded = append(degraded, peer)
		}
	}
	sort.Strings(degraded)
	return degraded
}

func chaosMetricsSnippet(raw string) string {
	lines := make([]string, 0)
	for _, line := range strings.Split(raw, "\n") {
		if strings.Contains(line, "trending_merge_") {
			lines = append(lines, strings.TrimSpace(line))
		}
	}
	if len(lines) == 0 {
		if raw == "" {
			return "<пусто>"
		}
		if len(raw) > 2000 {
			raw = raw[:2000]
		}
		return strings.TrimSpace(raw)
	}
	if len(lines) > 40 {
		lines = append(lines[:40], "... (сокращено)")
	}
	return strings.Join(lines, "\n")
}

func startChaosEventStream(brokers []string, topic, runID string) func(*testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	errCh := make(chan error, 64)

	go func() {
		defer close(done)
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
				select {
				case errCh <- fmt.Errorf("закрытие Kafka writer: %w", err):
				default:
				}
			}
		}()

		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		var seq int64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				seq++
				query := fmt.Sprintf("chaos-%s-q-%d", runID, seq)
				event := models.SearchEvent{
					EventID:   fmt.Sprintf("chaos-%s-%d", runID, seq),
					Query:     query,
					UserID:    fmt.Sprintf("chaos-user-%s-%d", runID, seq),
					Timestamp: time.Now().UnixMilli(),
				}
				payload, err := json.Marshal(event)
				if err != nil {
					select {
					case errCh <- fmt.Errorf("маршалинг chaos-события: %w", err):
					default:
					}
					continue
				}
				writeCtx, writeCancel := context.WithTimeout(ctx, 500*time.Millisecond)
				err = writer.WriteMessages(writeCtx, kafka.Message{Key: []byte(query), Value: payload})
				writeCancel()
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					select {
					case errCh <- fmt.Errorf("запись chaos-события в Kafka: %w", err):
					default:
					}
				}
			}
		}
	}()

	return func(t *testing.T) {
		t.Helper()
		cancel()
		<-done
		for {
			select {
			case err := <-errCh:
				t.Logf("chaos event stream: %v", err)
			default:
				return
			}
		}
	}
}
