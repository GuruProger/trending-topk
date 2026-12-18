package storage

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedisAntiBot_TokenBucketAndStats(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newRedisTestClient(t, mr)
	ab := NewRedisAntiBot(client, "test", AntiBotConfig{
		MaxTokens:      2,
		RefillInterval: time.Minute,
		TTL:            5 * time.Minute,
	})

	assert.True(t, ab.Allow("user-1", "iphone"))
	assert.True(t, ab.Allow("user-1", "iphone"))
	assert.False(t, ab.Allow("user-1", "iphone"), "третий запрос должен блокироваться")

	total, blocked := ab.Stats()
	assert.Equal(t, int64(3), total)
	assert.Equal(t, int64(1), blocked)

	keys := mr.Keys()
	require.Len(t, keys, 1)
	assert.True(t, strings.HasPrefix(keys[0], "test:antibot:"))
	assert.Len(t, keys[0], len("test:antibot:")+64)
	assert.Positive(t, mr.TTL(keys[0]))
}

func TestRedisAntiBot_SharesLimitBetweenReplicas(t *testing.T) {
	mr := miniredis.RunT(t)
	replicaA := NewRedisAntiBot(newRedisTestClient(t, mr), "test", AntiBotConfig{
		MaxTokens: 1, RefillInterval: time.Minute, TTL: time.Minute,
	})
	replicaB := NewRedisAntiBot(newRedisTestClient(t, mr), "test", AntiBotConfig{
		MaxTokens: 1, RefillInterval: time.Minute, TTL: time.Minute,
	})

	assert.True(t, replicaA.Allow("user-1", "iphone"))
	assert.False(t, replicaB.Allow("user-1", "iphone"), "лимит пары общий для реплик через Redis")

	_, blocked := replicaB.Stats()
	assert.Equal(t, int64(1), blocked)
}

func TestRedisAntiBot_DifferentPairsAndEmptyUser(t *testing.T) {
	mr := miniredis.RunT(t)
	ab := NewRedisAntiBot(newRedisTestClient(t, mr), "test", AntiBotConfig{
		MaxTokens: 1, RefillInterval: time.Minute, TTL: time.Minute,
	})

	assert.True(t, ab.Allow("user-1", "iphone"))
	assert.True(t, ab.Allow("user-1", "samsung"), "другой query — отдельная корзина")
	assert.True(t, ab.Allow("user-2", "iphone"), "другой user_id — отдельная корзина")
	assert.Len(t, mr.Keys(), 3)

	for i := 0; i < 5; i++ {
		assert.True(t, ab.Allow("", "iphone"), "события без user_id не лимитируются")
	}
	assert.Len(t, mr.Keys(), 3, "пустой user_id не создаёт ключей Redis")

	total, blocked := ab.Stats()
	assert.Equal(t, int64(8), total)
	assert.Zero(t, blocked)
}

func TestRedisAntiBot_RefillAfterInterval(t *testing.T) {
	mr := miniredis.RunT(t)
	ab := NewRedisAntiBot(newRedisTestClient(t, mr), "test", AntiBotConfig{
		MaxTokens: 1, RefillInterval: 100 * time.Millisecond, TTL: time.Minute,
	})

	assert.True(t, ab.Allow("user-1", "iphone"))
	assert.False(t, ab.Allow("user-1", "iphone"))

	time.Sleep(160 * time.Millisecond)
	assert.True(t, ab.Allow("user-1", "iphone"), "токен должен восстановиться после RefillInterval")
}

func TestRedisAntiBot_ConcurrentLimit(t *testing.T) {
	mr := miniredis.RunT(t)
	ab := NewRedisAntiBot(newRedisTestClient(t, mr), "test", AntiBotConfig{
		MaxTokens: 5, RefillInterval: 10 * time.Minute, TTL: time.Minute,
	})

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ab.Allow("user-1", "iphone") {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()

	assert.Equal(t, int64(5), allowed.Load(), "атомарный Lua-скрипт не должен пропускать больше maxTokens")
	total, blocked := ab.Stats()
	assert.Equal(t, int64(20), total)
	assert.Equal(t, int64(15), blocked)
}

func TestRedisAntiBot_FailOpenWhenRedisUnavailable(t *testing.T) {
	mr := miniredis.RunT(t)
	ab := NewRedisAntiBot(newRedisTestClient(t, mr), "test", AntiBotConfig{
		MaxTokens: 1, RefillInterval: time.Minute, TTL: time.Minute,
	})
	mr.Close()

	assert.True(t, ab.Allow("user-1", "iphone"), "при недоступном Redis анти-бот fail-open")
	total, blocked := ab.Stats()
	assert.Equal(t, int64(1), total)
	assert.Zero(t, blocked)
}

func TestRedisAntiBot_DefaultsAndPrefix(t *testing.T) {
	mr := miniredis.RunT(t)
	ab := NewRedisAntiBot(newRedisTestClient(t, mr), "prefix:", AntiBotConfig{})

	defaults := DefaultOptions().AntiBot
	assert.Equal(t, defaults.MaxTokens, ab.maxTokens)
	assert.Equal(t, defaults.RefillInterval, ab.refillInterval)
	assert.Equal(t, defaults.TTL, ab.ttl)

	for i := 0; i < defaults.MaxTokens; i++ {
		assert.True(t, ab.Allow("user-1", "query"))
	}
	assert.False(t, ab.Allow("user-1", "query"))

	keys := mr.Keys()
	require.Len(t, keys, 1)
	assert.True(t, strings.HasPrefix(keys[0], "prefix:antibot:"))
	assert.NotContains(t, keys[0], "user-1")
	assert.NotContains(t, keys[0], "query")
}

func TestRedisAntiBot_UsesRedisTimeNotClientClock(t *testing.T) {
	mr := miniredis.RunT(t)
	// Серверные часы Redis отстают от клиентских на час: при расчёте по
	// клиентскому времени второй запрос ошибочно получил бы токен.
	mr.SetTime(time.Now().Add(-time.Hour))
	ab := NewRedisAntiBot(newRedisTestClient(t, mr), "test", AntiBotConfig{
		MaxTokens: 1, RefillInterval: time.Hour, TTL: 5 * time.Minute,
	})

	assert.True(t, ab.Allow("user-1", "iphone"))
	assert.False(t, ab.Allow("user-1", "iphone"), "пополнение должно считаться по Redis TIME")
}
