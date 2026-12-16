package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad_Defaults(t *testing.T) {
	cfg := Load()

	assert.Equal(t, "8080", cfg.Server.Port)
	assert.Empty(t, cfg.Server.APIToken)
	assert.Equal(t, []string{"localhost:9092"}, cfg.Kafka.Brokers)
	assert.Equal(t, 100000, cfg.Kafka.DedupCacheSize)
	assert.Equal(t, 5*time.Minute, cfg.Storage.WindowSize)
	assert.Equal(t, time.Second, cfg.Storage.BucketSize)
	assert.Equal(t, 500*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Empty(t, cfg.Storage.StopListFile)
	assert.Equal(t, 100000, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 3, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 2*time.Second, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 5*time.Minute, cfg.Storage.AntiBot.TTL)
	require.NoError(t, cfg.Validate())
}

func TestLoad_StorageEnvOverrides(t *testing.T) {
	t.Setenv("STORAGE_WINDOW_SIZE", "10m")
	t.Setenv("STORAGE_BUCKET_SIZE", "2s")
	t.Setenv("STORAGE_CACHE_TTL", "250ms")
	t.Setenv("STORAGE_STOPLIST_FILE", "/tmp/stoplist.json")
	t.Setenv("ANTIBOT_CACHE_SIZE", "500")
	t.Setenv("ANTIBOT_MAX_TOKENS", "7")
	t.Setenv("ANTIBOT_REFILL_INTERVAL", "1500ms")
	t.Setenv("ANTIBOT_TTL", "10m")
	t.Setenv("CONSUMER_DEDUP_CACHE_SIZE", "2500")
	t.Setenv("API_TOKEN", "secret-token")

	cfg := Load()

	assert.Equal(t, 10*time.Minute, cfg.Storage.WindowSize)
	assert.Equal(t, 2*time.Second, cfg.Storage.BucketSize)
	assert.Equal(t, 250*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Equal(t, "/tmp/stoplist.json", cfg.Storage.StopListFile)
	assert.Equal(t, 500, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 7, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 1500*time.Millisecond, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 10*time.Minute, cfg.Storage.AntiBot.TTL)
	assert.Equal(t, 2500, cfg.Kafka.DedupCacheSize)
	assert.Equal(t, "secret-token", cfg.Server.APIToken)
	require.NoError(t, cfg.Validate())
}

func TestLoad_InvalidEnvFallsBackToDefaults(t *testing.T) {
	t.Setenv("STORAGE_WINDOW_SIZE", "not-a-duration")
	t.Setenv("STORAGE_BUCKET_SIZE", "0s")
	t.Setenv("STORAGE_CACHE_TTL", "not-a-duration")
	t.Setenv("ANTIBOT_CACHE_SIZE", "-5")
	t.Setenv("ANTIBOT_MAX_TOKENS", "abc")
	t.Setenv("ANTIBOT_REFILL_INTERVAL", "0s")
	t.Setenv("ANTIBOT_TTL", "-1m")
	t.Setenv("CONSUMER_DEDUP_CACHE_SIZE", "-10")

	cfg := Load()

	assert.Equal(t, 5*time.Minute, cfg.Storage.WindowSize)
	assert.Equal(t, time.Second, cfg.Storage.BucketSize)
	assert.Equal(t, 500*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Equal(t, 100000, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 3, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 2*time.Second, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 5*time.Minute, cfg.Storage.AntiBot.TTL)
	assert.Equal(t, 100000, cfg.Kafka.DedupCacheSize)
}

func TestConfig_ValidateRejectsInconsistentValues(t *testing.T) {
	valid := func() *Config {
		return &Config{
			Server: ServerConfig{Port: "8080"},
			Kafka: KafkaConfig{
				Brokers:        []string{"localhost:9092"},
				DedupCacheSize: 1000,
			},
			Storage: StorageConfig{WindowSize: 5 * time.Minute, BucketSize: time.Second, CacheTTL: 500 * time.Millisecond, AntiBot: AntiBotConfig{CacheSize: 100, MaxTokens: 3, RefillInterval: time.Second, TTL: time.Minute}},
		}
	}

	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"empty port", func(c *Config) { c.Server.Port = "" }},
		{"non-numeric port", func(c *Config) { c.Server.Port = "http" }},
		{"port out of range", func(c *Config) { c.Server.Port = "70000" }},
		{"empty brokers", func(c *Config) { c.Kafka.Brokers = nil }},
		{"blank broker", func(c *Config) { c.Kafka.Brokers = []string{"localhost:9092", " "} }},
		{"zero dedup cache", func(c *Config) { c.Kafka.DedupCacheSize = 0 }},
		{"bucket below second", func(c *Config) { c.Storage.BucketSize = 500 * time.Millisecond }},
		{"bucket fractional seconds", func(c *Config) { c.Storage.BucketSize = 1500 * time.Millisecond }},
		{"window smaller than bucket", func(c *Config) { c.Storage.WindowSize = 500 * time.Millisecond }},
		{"window not divisible", func(c *Config) { c.Storage.WindowSize = 5*time.Second + 500*time.Millisecond }},
		{"zero cache ttl", func(c *Config) { c.Storage.CacheTTL = 0 }},
		{"zero anti-bot max tokens", func(c *Config) { c.Storage.AntiBot.MaxTokens = 0 }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			require.NoError(t, cfg.Validate())
			tc.mutate(cfg)
			assert.Error(t, cfg.Validate())
		})
	}
}
