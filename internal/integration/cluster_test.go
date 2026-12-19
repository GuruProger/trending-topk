//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/storage"
)

type internalTop struct {
	Queries []storage.QueryCount `json:"queries"`
	Count   int                  `json:"count"`
}

// TestMultiReplicaMerge проверяет горизонтальное масштабирование: две реплики
// в одном consumer group делят партиции Kafka (hash(query)), каждая считает
// локальный top-K, а API через internal-listener /internal/top собирает глобальный merge.
// Запускается только при заданных CLUSTER_REPLICA_URLS (публичные URL) и
// CLUSTER_INTERNAL_URLS (internal-listener URL в том же порядке; см. docker-compose.cluster.yml).
func TestMultiReplicaMerge(t *testing.T) {
	rawReplicas := strings.TrimSpace(os.Getenv("CLUSTER_REPLICA_URLS"))
	if rawReplicas == "" {
		t.Skip("CLUSTER_REPLICA_URLS не задан: тест мульти-реплики пропущен")
	}
	replicas := splitNonEmpty(rawReplicas)
	require.GreaterOrEqual(t, len(replicas), 2, "нужны минимум две реплики")

	rawInternal := strings.TrimSpace(os.Getenv("CLUSTER_INTERNAL_URLS"))
	if rawInternal == "" {
		t.Fatalf("CLUSTER_INTERNAL_URLS не задан: нужны internal URL реплик в том же порядке, что и CLUSTER_REPLICA_URLS")
	}
	internalURLs := splitNonEmpty(rawInternal)
	if rawParts := strings.Split(rawInternal, ","); len(rawParts) != len(replicas) || len(internalURLs) != len(replicas) {
		t.Fatalf("CLUSTER_INTERNAL_URLS содержит %d элементов (%d непустых URL), а CLUSTER_REPLICA_URLS — %d: списки должны совпадать по количеству и порядку",
			len(rawParts), len(internalURLs), len(replicas))
	}

	token := os.Getenv("INTERNAL_TOKEN")
	brokers := kafkaBrokers()
	topic := envOr("KAFKA_TOPIC", "search_events")

	client := &http.Client{Timeout: 3 * time.Second}
	for _, replica := range replicas {
		waitForHealth(t, client, replica)
	}

	// Публичный listener не должен обслуживать internal endpoint.
	for _, replica := range replicas {
		status, body, err := httpGet(client, replica+"/internal/top")
		require.NoError(t, err, "GET /internal/top на публичном URL %s", replica)
		require.Equal(t, http.StatusNotFound, status,
			"публичный порт реплики %s не должен обслуживать /internal/top; тело: %s",
			replica, strings.TrimSpace(string(body)))
	}

	// Если включён INTERNAL_TOKEN, internal /internal/top без токена обязан вернуть 401.
	if token != "" {
		status, _, err := httpGet(client, internalURLs[0]+"/internal/top")
		require.NoError(t, err)
		require.Equal(t, http.StatusUnauthorized, status, "internal endpoint должен требовать токен")
	}

	// Даём consumer'ам время войти в группу и получить назначения партиций.
	time.Sleep(3 * time.Second)

	runID := strconv.FormatInt(time.Now().UnixNano(), 10)
	now := time.Now().UnixMilli()
	expected := make(map[string]int)
	messages := make([]kafka.Message, 0)
	for i := 0; i < 24; i++ {
		query := fmt.Sprintf("cluster-%s-q%02d", runID, i)
		count := (i % 5) + 1
		expected[query] = count
		for j := 0; j < count; j++ {
			event := models.SearchEvent{
				EventID:   fmt.Sprintf("cluster-%s-%d-%d", runID, i, j),
				Query:     query,
				Timestamp: now,
				UserID:    fmt.Sprintf("cluster-user-%s-%d-%d", runID, i, j),
			}
			payload, err := json.Marshal(event)
			require.NoError(t, err)
			messages = append(messages, kafka.Message{Key: []byte(query), Value: payload})
		}
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		BatchTimeout: 10 * time.Millisecond,
		BatchSize:    100,
		RequiredAcks: kafka.RequireOne,
	}
	defer func() { _ = writer.Close() }()
	writeCtx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	require.NoError(t, writer.WriteMessages(writeCtx, messages...))
	t.Logf("отправлено %d событий по %d запросам (hash(query) партиционирование)", len(messages), len(expected))

	// Ждём, пока сумма локальных top-K реплик (снятых с internal URL) сойдётся
	// с ожидаемыми счётчиками.
	localPerReplica := waitForClusterCounts(t, client, internalURLs, token, runID, expected)

	// Каждая реплика должна владеть хотя бы частью запросов (партиции распределены).
	for i, entries := range localPerReplica {
		assert.NotEmpty(t, entries, "реплика %s (internal %s) не обработала ни одного запроса", replicas[i], internalURLs[i])
	}

	// Запросы одного query не должны одновременно присутствовать в обеих репликах.
	// (При стабильном assignment один query хешируется в одну партицию одного owner'а.)
	seen := make(map[string]string)
	for i, entries := range localPerReplica {
		for _, entry := range entries {
			if owner, ok := seen[entry.Query]; ok {
				assert.Equal(t, owner, replicas[i], "query %q найден одновременно на репликах %s и %s", entry.Query, owner, replicas[i])
			}
			seen[entry.Query] = replicas[i]
		}
	}

	// Глобальный API на каждой реплике должен вернуть объединённый top с
	// сортировкой count desc, query asc (проверяем порядок отфильтрованных query).
	expectedOrder := sortedExpectedQueries(expected)
	for _, replica := range replicas {
		got := fetchGlobalQueries(t, client, replica, runID, 100)
		require.Equal(t, expectedOrder, got, "реплика %s вернула неверный глобальный top", replica)
	}
	t.Logf("глобальный merge совпал на %d репликах (public URL): %d запросов, порядок count desc/query asc", len(replicas), len(expected))
}

func splitNonEmpty(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimRight(strings.TrimSpace(part), "/"); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func fetchInternalTop(client *http.Client, baseURL, token, runID string, limit int) ([]storage.QueryCount, error) {
	url := baseURL + "/internal/top?limit=" + strconv.Itoa(limit)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return nil, fmt.Errorf("GET %s: статус %d: %s", url, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var body internalTop
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&body); err != nil {
		return nil, fmt.Errorf("декодирование %s: %w", url, err)
	}
	filtered := make([]storage.QueryCount, 0, len(body.Queries))
	for _, entry := range body.Queries {
		if strings.Contains(entry.Query, runID) {
			filtered = append(filtered, entry)
		}
	}
	return filtered, nil
}

func waitForClusterCounts(t *testing.T, client *http.Client, internalURLs []string, token, runID string, expected map[string]int) [][]storage.QueryCount {
	t.Helper()
	deadline := time.Now().Add(trendingTimeout)
	var lastErr error
	for {
		snapshot := make([][]storage.QueryCount, len(internalURLs))
		totals := make(map[string]int)
		ok := true
		for i, internalURL := range internalURLs {
			entries, err := fetchInternalTop(client, internalURL, token, runID, 1000)
			if err != nil {
				lastErr = err
				ok = false
				break
			}
			snapshot[i] = entries
			for _, entry := range entries {
				totals[entry.Query] += entry.Count
			}
		}
		if ok && len(totals) == len(expected) {
			matched := true
			for query, want := range expected {
				if totals[query] != want {
					matched = false
					break
				}
			}
			if matched {
				return snapshot
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("реплики не сошлись по счётчикам за %s: ожидалось %d query, получено %d; последняя ошибка: %v",
				trendingTimeout, len(expected), len(totals), lastErr)
		}
		time.Sleep(pollInterval)
	}
}

func sortedExpectedQueries(expected map[string]int) []string {
	queries := make([]string, 0, len(expected))
	for query := range expected {
		queries = append(queries, query)
	}
	sort.Slice(queries, func(i, j int) bool {
		ci, cj := expected[queries[i]], expected[queries[j]]
		if ci != cj {
			return ci > cj
		}
		return queries[i] < queries[j]
	})
	return queries
}

func fetchGlobalQueries(t *testing.T, client *http.Client, baseURL, runID string, limit int) []string {
	t.Helper()
	deadline := time.Now().Add(trendingTimeout)
	var lastErr error
	for {
		status, body, err := httpGet(client, baseURL+"/api/v1/trending?limit="+strconv.Itoa(limit))
		if err == nil && status == http.StatusOK {
			var resp trendingResponse
			if decodeErr := json.Unmarshal(body, &resp); decodeErr == nil {
				filtered := make([]string, 0, len(resp.Queries))
				for _, query := range resp.Queries {
					if strings.Contains(query, runID) {
						filtered = append(filtered, query)
					}
				}
				return filtered
			} else {
				lastErr = decodeErr
			}
		} else if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("статус %d", status)
		}
		if time.Now().After(deadline) {
			t.Fatalf("не удалось получить глобальный top с %s: %v", baseURL, lastErr)
		}
		time.Sleep(pollInterval)
	}
}
