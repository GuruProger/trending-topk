package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

// antiBotTokenBucketScript атомарно применяет Token Bucket в Redis: читает
// tokens/ts, пополняет токены по времени сервера Redis, списывает один токен
// при наличии, сохраняет состояние и TTL. Возвращает 1 (разрешено) или 0.
//
// Время берётся из Redis TIME внутри скрипта, а не из часов клиента: расхождение
// часов реплик не влияет на общий лимит.
//
// KEYS[1] — hash ключ пары (userID, query)
// ARGV[1] — maxTokens, ARGV[2] — refillIntervalMs, ARGV[3] — ttlMs
var antiBotTokenBucketScript = redis.NewScript(`
local redis_time = redis.call('TIME')
local now = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)
local tokens = tonumber(redis.call('HGET', KEYS[1], 'tokens'))
local ts = tonumber(redis.call('HGET', KEYS[1], 'ts'))
local max_tokens = tonumber(ARGV[1])
local refill_ms = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])

if tokens == nil or ts == nil then
  tokens = max_tokens
  ts = now
else
  local elapsed = now - ts
  if elapsed < 0 then
    elapsed = 0
  end
  local add = math.floor(elapsed / refill_ms)
  if add > 0 then
    tokens = math.min(max_tokens, tokens + add)
    ts = now
  end
end

local allowed = 0
if tokens > 0 then
  tokens = tokens - 1
  allowed = 1
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(ts))
redis.call('PEXPIRE', KEYS[1], ttl_ms)
return allowed
`)

// RedisAntiBot — разделяемый между репликами анти-бот.
//
// Модель согласованности:
//   - состояние корзины (tokens/ts) хранится в Redis hash с TTL = AntiBotConfig.TTL;
//   - пополнение и списание атомарны (Lua-скрипт): параллельные запросы с разных
//     реплик не превышают лимит maxTokens;
//   - при недоступном Redis анти-бот fail-open (запрос пропускается), ошибка логируется;
//   - события без user_id не лимитируются; ключ — SHA-256(userID + "\x00" + query),
//     поэтому userID/query произвольной длины не ломают ключи Redis;
//   - локальный gauge размера кэша (trending_antibot_cache_size) в Redis-режиме не ведётся.
type RedisAntiBot struct {
	client         *redis.Client
	keyPrefix      string
	maxTokens      int
	refillInterval time.Duration
	ttl            time.Duration

	totalRequests   atomic.Int64
	blockedRequests atomic.Int64
}

// NewRedisAntiBot создает разделяемый анти-бот с параметрами Token Bucket.
func NewRedisAntiBot(client *redis.Client, prefix string, cfg AntiBotConfig) *RedisAntiBot {
	cfg = normalizeAntiBotConfig(cfg)
	return &RedisAntiBot{
		client:         client,
		keyPrefix:      normalizeRedisPrefix(prefix) + ":antibot:",
		maxTokens:      cfg.MaxTokens,
		refillInterval: cfg.RefillInterval,
		ttl:            cfg.TTL,
	}
}

// Allow проверяет, разрешен ли запрос от пользователя.
func (ab *RedisAntiBot) Allow(userID, query string) bool {
	ab.totalRequests.Add(1)

	if userID == "" {
		return true
	}

	sum := sha256.Sum256([]byte(userID + "\x00" + query))
	key := ab.keyPrefix + hex.EncodeToString(sum[:])

	ctx, cancel := context.WithTimeout(context.Background(), redisOpTimeout)
	defer cancel()

	refillMs := ab.refillInterval.Milliseconds()
	if refillMs < 1 {
		refillMs = 1
	}
	ttlMs := ab.ttl.Milliseconds()
	if ttlMs < 1 {
		ttlMs = 1
	}

	allowed, err := antiBotTokenBucketScript.Run(ctx, ab.client, []string{key},
		ab.maxTokens, refillMs, ttlMs).Int()
	if err != nil {
		slog.Warn("анти-бот Redis недоступен, пропускаем запрос (fail-open)", "error", err)
		return true
	}
	if allowed == 1 {
		return true
	}

	ab.blockedRequests.Add(1)
	metrics.AntiBotBlockedTotal.Inc()
	return false
}

// Stats возвращает накопленную локальную статистику вызовов Allow.
func (ab *RedisAntiBot) Stats() (total, blocked int64) {
	return ab.totalRequests.Load(), ab.blockedRequests.Load()
}
