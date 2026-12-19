package consumer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/redis/go-redis/v9"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

const (
	// defaultDedupTTL — TTL ключа дедупликации в Redis.
	defaultDedupTTL = time.Hour
	// dedupRedisTimeout ограничивает операцию Redis на горячем пути.
	dedupRedisTimeout = 500 * time.Millisecond
)

// DedupStore — хранилище дедупликации event_id.
// CheckAndRemember возвращает duplicate=true, если event_id уже встречался,
// и запоминает новый event_id. Ошибка означает недоступность хранилища;
// consumer в этом случае работает fail-open (пропускает событие дальше).
type DedupStore interface {
	CheckAndRemember(ctx context.Context, eventID string) (duplicate bool, err error)
}

// LocalDedup — LRU-кэш event_id в памяти процесса.
type LocalDedup struct {
	cache *lru.Cache[string, struct{}]
}

// NewLocalDedup создает локальный LRU-кэш заданного размера.
func NewLocalDedup(size int) *LocalDedup {
	if size <= 0 {
		size = defaultDedupCacheSize
	}
	cache, err := lru.New[string, struct{}](size)
	if err != nil {
		// lru.New возвращает ошибку только для size <= 0, который уже исправлен.
		cache, _ = lru.New[string, struct{}](defaultDedupCacheSize)
	}
	d := &LocalDedup{cache: cache}
	metrics.DedupCacheSize.Set(0)
	return d
}

// CheckAndRemember проверяет и запоминает event_id в LRU.
func (d *LocalDedup) CheckAndRemember(_ context.Context, eventID string) (bool, error) {
	duplicate, _ := d.cache.ContainsOrAdd(eventID, struct{}{})
	metrics.DedupCacheSize.Set(float64(d.cache.Len()))
	return duplicate, nil
}

// Len возвращает текущее число элементов в LRU.
func (d *LocalDedup) Len() int {
	return d.cache.Len()
}

// RedisDedup — разделяемая дедупликация event_id через Redis SET NX EX.
// Ключ — <prefix>:dedup:<sha256(event_id)>, поэтому длина event_id не влияет
// на размер ключа. После успешного SET NX событие считается обработанным
// на всех репликах и после рестарта в пределах TTL.
type RedisDedup struct {
	client *redis.Client
	prefix string
	ttl    time.Duration
}

// NewRedisDedup создает Redis-дедупликацию. client принадлежит этому объекту:
// Close закрывает его.
func NewRedisDedup(client *redis.Client, prefix string, ttl time.Duration) *RedisDedup {
	prefix = strings.TrimRight(strings.TrimSpace(prefix), ":")
	if prefix == "" {
		prefix = "trending-topk"
	}
	if ttl <= 0 {
		ttl = defaultDedupTTL
	}
	return &RedisDedup{
		client: client,
		prefix: prefix + ":dedup:",
		ttl:    ttl,
	}
}

// CheckAndRemember атомарно запоминает event_id через SET NX с TTL.
// Если ключ уже существует — возвращает duplicate=true.
func (d *RedisDedup) CheckAndRemember(ctx context.Context, eventID string) (bool, error) {
	sum := sha256.Sum256([]byte(eventID))
	key := d.prefix + hex.EncodeToString(sum[:])

	opCtx, cancel := context.WithTimeout(ctx, dedupRedisTimeout)
	defer cancel()

	added, err := d.client.SetNX(opCtx, key, 1, d.ttl).Result()
	if err != nil {
		return false, fmt.Errorf("redis SETNX %s: %w", key, err)
	}
	return !added, nil
}

// Close закрывает Redis-клиент.
func (d *RedisDedup) Close() error {
	return d.client.Close()
}
