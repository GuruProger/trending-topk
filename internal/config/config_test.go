package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLoad_Defaults(t *testing.T) {
	cfg := Load()

	assert.Equal(t, "8080", cfg.Server.Port)
	assert.Equal(t, []string{"localhost:9092"}, cfg.Kafka.Brokers)
	assert.Equal(t, 5*time.Minute, cfg.Storage.WindowSize)
	assert.Equal(t, time.Second, cfg.Storage.BucketSize)
	assert.Equal(t, 500*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Equal(t, 100000, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 3, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 2*time.Second, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 5*time.Minute, cfg.Storage.AntiBot.TTL)
}

func TestLoad_StorageEnvOverrides(t *testing.T) {
	t.Setenv("STORAGE_CACHE_TTL", "250ms")
	t.Setenv("ANTIBOT_CACHE_SIZE", "500")
	t.Setenv("ANTIBOT_MAX_TOKENS", "7")
	t.Setenv("ANTIBOT_REFILL_INTERVAL", "1500ms")
	t.Setenv("ANTIBOT_TTL", "10m")

	cfg := Load()

	assert.Equal(t, 250*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Equal(t, 500, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 7, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 1500*time.Millisecond, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 10*time.Minute, cfg.Storage.AntiBot.TTL)
}

func TestLoad_InvalidEnvFallsBackToDefaults(t *testing.T) {
	t.Setenv("STORAGE_CACHE_TTL", "not-a-duration")
	t.Setenv("ANTIBOT_CACHE_SIZE", "-5")
	t.Setenv("ANTIBOT_MAX_TOKENS", "abc")
	t.Setenv("ANTIBOT_REFILL_INTERVAL", "0s")
	t.Setenv("ANTIBOT_TTL", "-1m")

	cfg := Load()

	assert.Equal(t, 500*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Equal(t, 100000, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 3, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 2*time.Second, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 5*time.Minute, cfg.Storage.AntiBot.TTL)
}
