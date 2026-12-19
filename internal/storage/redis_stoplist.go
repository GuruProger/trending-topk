package storage

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

// redisOpTimeout ограничивает каждую операцию к Redis, чтобы недоступный
// внешний сервис не подвешивал горячий путь обработки событий.
const redisOpTimeout = 500 * time.Millisecond

func normalizeRedisPrefix(prefix string) string {
	prefix = strings.TrimRight(strings.TrimSpace(prefix), ":")
	if prefix == "" {
		prefix = "trending-topk"
	}
	return prefix
}

// RedisStopList — разделяемый между репликами стоп-лист на Redis SET.
//
// Модель согласованности:
//   - запись (Add/Remove) синхронно применяется в Redis: при ошибке возвращается
//     ошибка (API отвечает 500), локальный снапшот при этом не меняется;
//   - после успешной записи снапшот этой реплики обновляется сразу (read-your-writes);
//   - IsBlocked читает локальный снапшот и обновляет его из Redis не чаще, чем раз в
//     syncInterval, поэтому изменение с другой реплики становится видно на фильтрации
//     в пределах syncInterval (eventual consistency);
//   - GetAll всегда делает свежий SMEMBERS (с fallback на снапшот при ошибке);
//   - при недоступном Redis фильтрация fail-open по последнему известному снапшоту,
//     повторная попытка синхронизации — раз в syncInterval.
type RedisStopList struct {
	client       *redis.Client
	key          string
	syncInterval time.Duration
	now          func() time.Time

	mu       sync.RWMutex
	snapshot map[string]struct{}
	lastSync time.Time
	// version увеличивается после каждой успешной локальной записи. Чтение
	// из Redis применяется только если версия не менялась во время запроса:
	// это не даёт устаревшему SMEMBERS затереть read-your-writes.
	version uint64

	refreshMu sync.Mutex

	// afterSMEMBERS — тестовый хук, вызывается сразу после ответа SMEMBERS
	// и до применения результата к снапшоту.
	afterSMEMBERS func()
}

// NewRedisStopList создает разделяемый стоп-лист и делает начальную загрузку
// снапшота (ошибка не фатальна: снапшот останется пустым до следующей попытки).
func NewRedisStopList(client *redis.Client, prefix string, syncInterval time.Duration) *RedisStopList {
	if syncInterval <= 0 {
		syncInterval = time.Second
	}
	s := &RedisStopList{
		client:       client,
		key:          normalizeRedisPrefix(prefix) + ":stoplist:words",
		syncInterval: syncInterval,
		now:          time.Now,
		snapshot:     make(map[string]struct{}),
	}
	if err := s.refresh(); err != nil {
		slog.Warn("не удалось загрузить стоп-лист из Redis", "key", s.key, "error", err)
	}
	return s
}

// Ping проверяет доступность Redis для readiness-пробы.
func (s *RedisStopList) Ping(ctx context.Context) error {
	opCtx, cancel := context.WithTimeout(ctx, redisOpTimeout)
	defer cancel()
	return s.client.Ping(opCtx).Err()
}

// IsBlocked проверяет слово по локальному снапшоту, обновляя его при устаревании.
func (s *RedisStopList) IsBlocked(word string) bool {
	s.ensureFresh()
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.snapshot[word]
	return ok
}

// GetAll возвращает свежий список слов из Redis; при ошибке — последний снапшот.
// Если во время SMEMBERS успела завершиться локальная запись, чтение повторяется,
// чтобы не вернуть устаревший список и не потерять read-your-writes.
func (s *RedisStopList) GetAll() []string {
	const maxAttempts = 3

	for attempt := 0; attempt < maxAttempts; attempt++ {
		s.mu.RLock()
		version := s.version
		hook := s.afterSMEMBERS
		s.mu.RUnlock()

		ctx, cancel := context.WithTimeout(context.Background(), redisOpTimeout)
		words, err := s.client.SMembers(ctx, s.key).Result()
		cancel()
		if err != nil {
			slog.Warn("не удалось получить стоп-лист из Redis, отдаём снапшот", "key", s.key, "error", err)
			return s.sortedSnapshot()
		}
		if hook != nil {
			hook()
		}

		s.mu.Lock()
		if s.version == version {
			s.replaceSnapshotLocked(words)
			s.lastSync = s.now()
			s.mu.Unlock()
			return filterAndSortWords(words)
		}
		s.mu.Unlock()
	}

	// Под постоянной конкурентной записью возвращаем согласованный локальный
	// снапшот: он включает все локальные изменения (read-your-writes).
	return s.sortedSnapshot()
}

// Add добавляет слово в Redis и локальный снапшот.
func (s *RedisStopList) Add(word string) error {
	ctx, cancel := context.WithTimeout(context.Background(), redisOpTimeout)
	defer cancel()

	if err := s.client.SAdd(ctx, s.key, word).Err(); err != nil {
		return fmt.Errorf("redis SADD %s: %w", s.key, err)
	}

	s.mu.Lock()
	s.snapshot[word] = struct{}{}
	s.version++
	metrics.StopListSize.Set(float64(len(s.snapshot)))
	s.mu.Unlock()
	return nil
}

// Remove удаляет слово из Redis и локального снапшота.
func (s *RedisStopList) Remove(word string) error {
	ctx, cancel := context.WithTimeout(context.Background(), redisOpTimeout)
	defer cancel()

	if err := s.client.SRem(ctx, s.key, word).Err(); err != nil {
		return fmt.Errorf("redis SREM %s: %w", s.key, err)
	}

	s.mu.Lock()
	delete(s.snapshot, word)
	s.version++
	metrics.StopListSize.Set(float64(len(s.snapshot)))
	s.mu.Unlock()
	return nil
}

func (s *RedisStopList) ensureFresh() {
	s.mu.RLock()
	fresh := s.now().Sub(s.lastSync) < s.syncInterval
	s.mu.RUnlock()
	if fresh {
		return
	}

	s.refreshMu.Lock()
	defer s.refreshMu.Unlock()

	s.mu.RLock()
	fresh = s.now().Sub(s.lastSync) < s.syncInterval
	s.mu.RUnlock()
	if fresh {
		return
	}

	if err := s.refresh(); err != nil {
		slog.Warn("не удалось синхронизировать стоп-лист из Redis, используем снапшот",
			"key", s.key, "error", err)
	}
}

func (s *RedisStopList) refresh() error {
	s.mu.RLock()
	version := s.version
	hook := s.afterSMEMBERS
	s.mu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), redisOpTimeout)
	words, err := s.client.SMembers(ctx, s.key).Result()
	cancel()
	if err == nil && hook != nil {
		hook()
	}

	s.mu.Lock()
	// Фиксируем время попытки даже при ошибке, чтобы не долбить Redis на каждый
	// вызов IsBlocked; следующая попытка — через syncInterval.
	s.lastSync = s.now()
	if err == nil && s.version == version {
		s.replaceSnapshotLocked(words)
	}
	s.mu.Unlock()

	if err != nil {
		return fmt.Errorf("redis SMEMBERS %s: %w", s.key, err)
	}
	return nil
}

func filterAndSortWords(words []string) []string {
	result := make([]string, 0, len(words))
	for _, word := range words {
		if word != "" {
			result = append(result, word)
		}
	}
	sort.Strings(result)
	return result
}

func (s *RedisStopList) replaceSnapshotLocked(words []string) {
	snapshot := make(map[string]struct{}, len(words))
	for _, word := range words {
		if word == "" {
			continue
		}
		snapshot[word] = struct{}{}
	}
	s.snapshot = snapshot
	metrics.StopListSize.Set(float64(len(snapshot)))
}

func (s *RedisStopList) sortedSnapshot() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]string, 0, len(s.snapshot))
	for word := range s.snapshot {
		result = append(result, word)
	}
	sort.Strings(result)
	return result
}
