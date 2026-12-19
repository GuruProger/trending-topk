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
// Check возвращает duplicate=true, если event_id уже обработан и запомнен.
// Remember фиксирует event_id после успешного commit offset: падение между
// обработкой и commit приводит к повторной доставке, а не к ложному дублю.
// Ошибка означает недоступность хранилища; consumer работает fail-open.
type DedupStore interface {
	Check(ctx context.Context, eventID string) (duplicate bool, err error)
	Remember(ctx context.Context, eventID string) error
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

// Check проверяет event_id в локальном LRU без запоминания.
func (d *LocalDedup) Check(_ context.Context, eventID string) (bool, error) {
	return d.cache.Contains(eventID), nil
}

// Remember запоминает event_id в LRU после commit offset.
func (d *LocalDedup) Remember(_ context.Context, eventID string) error {
	d.cache.Add(eventID, struct{}{})
	metrics.DedupCacheSize.Set(float64(d.cache.Len()))
	return nil
}

// Len возвращает текущее число элементов в LRU.
func (d *LocalDedup) Len() int {
	return d.cache.Len()
}

// RedisDedup — разделяемая дедупликация event_id через Redis EXISTS + SET NX EX.
// Ключ — <prefix>:dedup:<sha256(event_id)>, поэтому длина event_id не влияет
// на размер ключа. Маркер ставится после commit offset, поэтому падение между
// обработкой и commit приводит к повторной доставке (at-least-once), а не к
// потере события.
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

func (d *RedisDedup) key(eventID string) string {
	sum := sha256.Sum256([]byte(eventID))
	return d.prefix + hex.EncodeToString(sum[:])
}

// Check проверяет наличие маркера event_id в Redis.
func (d *RedisDedup) Check(ctx context.Context, eventID string) (bool, error) {
	key := d.key(eventID)
	opCtx, cancel := context.WithTimeout(ctx, dedupRedisTimeout)
	defer cancel()

	exists, err := d.client.Exists(opCtx, key).Result()
	if err != nil {
		return false, fmt.Errorf("redis EXISTS %s: %w", key, err)
	}
	return exists > 0, nil
}

// Remember ставит маркер event_id через SET NX EX после commit offset.
// Если маркер уже появился из-за гонки, это не ошибка (at-least-once).
func (d *RedisDedup) Remember(ctx context.Context, eventID string) error {
	key := d.key(eventID)
	opCtx, cancel := context.WithTimeout(ctx, dedupRedisTimeout)
	defer cancel()

	if _, err := d.client.SetNX(opCtx, key, 1, d.ttl).Result(); err != nil {
		return fmt.Errorf("redis SETNX %s: %w", key, err)
	}
	return nil
}

// Close закрывает Redis-клиент.
func (d *RedisDedup) Close() error {
	return d.client.Close()
}
