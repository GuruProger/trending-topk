// Package cluster реализует сетевой merge top-K между репликами сервиса.
// Каждая реплика владеет частью Kafka-партиций (hash(query)) и считает локальный
// top-K; API-реплика опрашивает пиров через /internal/top и суммирует счётчики.
package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/storage"
)

const maxPeerResponseBytes = 16 << 20

// Options настраивает Merger.
type Options struct {
	// Peers — базовые URL остальных реплик (без завершающего слеша).
	// Пустой список — single-node режим без сетевых запросов.
	Peers   []string
	Timeout time.Duration
	Token   string
	Client  *http.Client
}

// Merger объединяет локальный top-K с top-K пиров.
type Merger struct {
	local   storage.TrendingStorage
	peers   []string
	timeout time.Duration
	token   string
	client  *http.Client
}

// NewMerger создает Merger. Для каждого пира запрашивается /internal/top?limit=N;
// глобальный top-K лежит в объединении локальных top-K, счётчики одинаковых query
// суммируются, сортировка — count desc, query asc.
func NewMerger(local storage.TrendingStorage, opts Options) *Merger {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	client := opts.Client
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	peers := make([]string, 0, len(opts.Peers))
	for _, peer := range opts.Peers {
		if trimmed := strings.TrimRight(strings.TrimSpace(peer), "/"); trimmed != "" {
			peers = append(peers, trimmed)
		}
	}
	return &Merger{
		local:   local,
		peers:   peers,
		timeout: timeout,
		token:   opts.Token,
		client:  client,
	}
}

// PeerCount возвращает число настроенных пиров.
func (m *Merger) PeerCount() int { return len(m.peers) }

type topResponse struct {
	Queries []storage.QueryCount `json:"queries"`
	Count   int                  `json:"count"`
}

type peerResult struct {
	peer    string
	entries []storage.QueryCount
	err     error
}

// GetTopEntries возвращает глобальный top-K и признак partial (хотя бы один пир
// не ответил). При ошибке/таймауте пира используются локальный и успешные ответы,
// чтобы деградация была частичной, а не полным отказом API.
func (m *Merger) GetTopEntries(ctx context.Context, limit int) ([]storage.QueryCount, bool) {
	if limit <= 0 {
		return []storage.QueryCount{}, false
	}
	start := time.Now()
	defer func() {
		metrics.MergeDurationSeconds.Observe(time.Since(start).Seconds())
	}()

	counts := make(map[string]int)
	for _, entry := range m.local.GetTopEntries(limit) {
		counts[entry.Query] += entry.Count
	}

	partial := false
	if len(m.peers) > 0 {
		mergeCtx, cancel := context.WithTimeout(ctx, m.timeout)
		defer cancel()

		results := make(chan peerResult, len(m.peers))
		var wg sync.WaitGroup
		for _, peer := range m.peers {
			wg.Add(1)
			go func(peer string) {
				defer wg.Done()
				entries, err := m.fetchPeer(mergeCtx, peer, limit)
				results <- peerResult{peer: peer, entries: entries, err: err}
			}(peer)
		}
		wg.Wait()
		close(results)

		for res := range results {
			if res.err != nil {
				// Отмена/таймаут контекста вызывающего (обрыв клиента или
				// middleware.Timeout) не означает недоступность пира: ответ всё
				// равно не будет доставлен, поэтому не искажаем partial/peer_up.
				if ctx.Err() != nil {
					continue
				}
				partial = true
				metrics.MergeRequestsTotal.WithLabelValues(res.peer, "error").Inc()
				metrics.MergePeerUp.WithLabelValues(res.peer).Set(0)
				slog.Warn("не удалось получить top-K от реплики-пира", "peer", res.peer, "error", res.err)
				continue
			}
			metrics.MergeRequestsTotal.WithLabelValues(res.peer, "ok").Inc()
			metrics.MergePeerUp.WithLabelValues(res.peer).Set(1)
			for _, entry := range res.entries {
				counts[entry.Query] += entry.Count
			}
		}
	}

	entries := make([]storage.QueryCount, 0, len(counts))
	for query, count := range counts {
		if count <= 0 {
			continue
		}
		entries = append(entries, storage.QueryCount{Query: query, Count: count})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Count != entries[j].Count {
			return entries[i].Count > entries[j].Count
		}
		return entries[i].Query < entries[j].Query
	})
	if len(entries) > limit {
		entries = entries[:limit]
	}
	if partial {
		metrics.MergePartialResultsTotal.Inc()
	}
	return entries, partial
}

// GetTop возвращает только имена query глобального top-K.
func (m *Merger) GetTop(ctx context.Context, limit int) ([]string, bool) {
	entries, partial := m.GetTopEntries(ctx, limit)
	queries := make([]string, 0, len(entries))
	for _, entry := range entries {
		queries = append(queries, entry.Query)
	}
	return queries, partial
}

func (m *Merger) fetchPeer(ctx context.Context, peer string, limit int) ([]storage.QueryCount, error) {
	url := peer + "/internal/top?limit=" + strconv.Itoa(limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("создание запроса: %w", err)
	}
	if m.token != "" {
		req.Header.Set("Authorization", "Bearer "+m.token)
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP запрос: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			slog.Warn("ошибка закрытия тела ответа пира", "peer", peer, "error", closeErr)
		}
	}()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("peer вернул статус %d", resp.StatusCode)
	}
	var body topResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxPeerResponseBytes)).Decode(&body); err != nil {
		return nil, fmt.Errorf("декодирование ответа: %w", err)
	}
	for _, entry := range body.Queries {
		if entry.Query == "" || entry.Count < 0 {
			return nil, fmt.Errorf("некорректная запись top-K от пира: query=%q count=%d", entry.Query, entry.Count)
		}
	}
	return body.Queries, nil
}
