package storage

import (
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2/expirable"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

// AntiBot защищает от накруток поисковых запросов.
// Использует Token Bucket алгоритм для ограничения частоты одинаковых запросов от одного пользователя.
type AntiBot struct {
	// LRU-кэш с автоматическим удалением старых записей.
	// Жесткий лимит размера защищает от OOM при DDoS-атаках.
	cache *lru.LRU[string, *tokenBucket]

	// Параметры rate limiting
	maxTokens      int           // Максимальное количество токенов
	refillInterval time.Duration // Время восстановления одного токена

	// Счетчики для мониторинга и отладки.
	// Используем atomic, чтобы не блокировать горячий путь мьютексами.
	totalRequests   atomic.Int64
	blockedRequests atomic.Int64

	// createMu сериализует только создание новых корзин при промахе кэша,
	// чтобы два параллельных первых запроса не создали два разных bucket
	// и оба не получили разрешение. Попадания в кэш идут без этого мьютекса.
	createMu sync.Mutex
}

type tokenBucket struct {
	mu         sync.Mutex
	tokens     int       // Текущее количество доступных токенов
	lastRefill time.Time // Время последнего пополнения
}

// NewAntiBot создает экземпляр анти-бота с заданными параметрами.
// cacheSize - максимальное количество отслеживаемых пар (userID, query).
// При превышении старые записи автоматически вытесняются.
// TTL записи в LRU-кэше равен размеру скользящего окна (5 минут).
func NewAntiBot(cacheSize int, maxTokens int, refillInterval time.Duration) *AntiBot {
	return NewAntiBotWithConfig(AntiBotConfig{
		CacheSize:      cacheSize,
		MaxTokens:      maxTokens,
		RefillInterval: refillInterval,
		TTL:            5 * time.Minute,
	})
}

// normalizeAntiBotConfig заменяет нулевые/отрицательные параметры значениями по умолчанию.
func normalizeAntiBotConfig(cfg AntiBotConfig) AntiBotConfig {
	defaults := DefaultOptions().AntiBot
	if cfg.CacheSize <= 0 {
		cfg.CacheSize = defaults.CacheSize
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = defaults.MaxTokens
	}
	if cfg.RefillInterval <= 0 {
		cfg.RefillInterval = defaults.RefillInterval
	}
	if cfg.TTL <= 0 {
		cfg.TTL = defaults.TTL
	}
	return cfg
}

// NewAntiBotWithConfig создает экземпляр анти-бота с полным набором параметров.
func NewAntiBotWithConfig(cfg AntiBotConfig) *AntiBot {
	cfg = normalizeAntiBotConfig(cfg)

	// TTL соответствует размеру sliding window:
	// если пользователь не делал запросов 5 минут, его данные удаляются.
	cache := lru.NewLRU[string, *tokenBucket](cfg.CacheSize, nil, cfg.TTL)

	return &AntiBot{
		cache:          cache,
		maxTokens:      cfg.MaxTokens,
		refillInterval: cfg.RefillInterval,
	}
}

// Allow проверяет, разрешен ли запрос от пользователя.
// Возвращает true, если запрос следует принять, false - если это накрутка.
//
// События без user_id не лимитируются: без стабильного идентификатора
// отслеживать частоту одного пользователя невозможно, а синтетический
// уникальный ID на каждое событие лишь забивал бы LRU-кэш.
func (ab *AntiBot) Allow(userID, query string) bool {
	ab.totalRequests.Add(1)

	if userID == "" {
		return true
	}

	key := userID + ":" + query

	bucket, ok := ab.cache.Get(key)
	if !ok {
		// Первый запрос от этого пользователя - создаем полную корзину токенов.
		// Двойная проверка под createMu исключает гонку создания двух разных корзин.
		ab.createMu.Lock()
		bucket, ok = ab.cache.Get(key)
		if !ok {
			bucket = &tokenBucket{
				tokens:     ab.maxTokens,
				lastRefill: time.Now(),
			}
			ab.cache.Add(key, bucket)

			// Обновляем метрику размера кэша при добавлении новой записи
			metrics.AntiBotCacheSize.Set(float64(ab.cache.Len()))
		}
		ab.createMu.Unlock()
	}

	bucket.mu.Lock()
	defer bucket.mu.Unlock()

	// Пополняем токены в зависимости от прошедшего времени
	now := time.Now()
	elapsed := now.Sub(bucket.lastRefill)
	tokensToAdd := int(elapsed / ab.refillInterval)

	if tokensToAdd > 0 {
		bucket.tokens += tokensToAdd
		if bucket.tokens > ab.maxTokens {
			bucket.tokens = ab.maxTokens
		}
		bucket.lastRefill = now
	}

	// Проверяем наличие токенов
	if bucket.tokens > 0 {
		bucket.tokens--
		return true
	}

	ab.blockedRequests.Add(1)
	metrics.AntiBotBlockedTotal.Inc()
	return false
}

// Stats возвращает накопленную статистику работы анти-бота.
// Используется для метрик и отладки, не блокирует основной поток.
func (ab *AntiBot) Stats() (total, blocked int64) {
	return ab.totalRequests.Load(), ab.blockedRequests.Load()
}
