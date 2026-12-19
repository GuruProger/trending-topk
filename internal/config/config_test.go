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
	assert.Empty(t, cfg.Server.APITokenPrevious)
	assert.Empty(t, cfg.Server.APIReadToken)
	assert.Empty(t, cfg.Server.APIReadTokenPrevious)
	assert.Equal(t, "*", cfg.Server.CORSAllowedOrigin)
	assert.Equal(t, "info", cfg.Server.LogLevel)
	assert.False(t, cfg.Server.EnablePprof)
	assert.Empty(t, cfg.Server.PeerURLs)
	assert.Empty(t, cfg.Server.InternalToken)
	assert.Equal(t, 2*time.Second, cfg.Server.MergeTimeout)
	assert.Equal(t, "8081", cfg.Server.InternalPort)
	assert.Zero(t, cfg.Server.RateLimitRPS)
	assert.Equal(t, 200, cfg.Server.RateLimitBurst)
	assert.Equal(t, 10000, cfg.Server.RateLimitMaxClients)
	assert.Equal(t, []string{"localhost:9092"}, cfg.Kafka.Brokers)
	assert.Equal(t, 100000, cfg.Kafka.DedupCacheSize)
	assert.Equal(t, time.Hour, cfg.Kafka.DedupTTL)
	assert.Equal(t, "search_events_dlq", cfg.Kafka.DLQTopic)
	assert.Equal(t, 5*time.Minute, cfg.Storage.WindowSize)
	assert.Equal(t, time.Second, cfg.Storage.BucketSize)
	assert.Equal(t, 500*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Empty(t, cfg.Storage.StopListFile)
	assert.Equal(t, 256, cfg.Storage.MaxQueryLength)
	assert.Equal(t, 100000, cfg.Storage.MaxUniqueQueries)
	assert.Equal(t, 1, cfg.Storage.Shards)
	assert.Empty(t, cfg.Storage.RedisURL)
	assert.Equal(t, "trending-topk", cfg.Storage.RedisKeyPrefix)
	assert.Equal(t, time.Second, cfg.Storage.RedisStopListSyncInterval)
	assert.Equal(t, 10*time.Second, cfg.Storage.SnapshotInterval)
	assert.Equal(t, 15*time.Minute, cfg.Storage.SnapshotTTL)
	assert.NotEmpty(t, cfg.Storage.ReplicaID)
	assert.Equal(t, 100000, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 3, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 2*time.Second, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 5*time.Minute, cfg.Storage.AntiBot.TTL)
	assert.Equal(t, "trending-topk", cfg.Observability.ServiceName)
	assert.Empty(t, cfg.Observability.TracingEndpoint)
	assert.Equal(t, 1.0, cfg.Observability.TracingSampleRatio)
	require.NoError(t, cfg.Validate())
}

func TestLoad_EnvOverrides(t *testing.T) {
	t.Setenv("SERVER_PORT", "9090")
	t.Setenv("API_TOKEN", "secret-token")
	t.Setenv("API_TOKEN_PREVIOUS", "old-token")
	t.Setenv("API_READ_TOKEN", "read-token")
	t.Setenv("API_READ_TOKEN_PREVIOUS", "old-read-token")
	t.Setenv("CORS_ALLOWED_ORIGIN", "https://widget.example")
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("ENABLE_PPROF", "true")
	t.Setenv("PEER_URLS", "http://app-a:8080, http://app-b:8080/")
	t.Setenv("INTERNAL_TOKEN", "internal-secret")
	t.Setenv("MERGE_TIMEOUT", "750ms")
	t.Setenv("INTERNAL_PORT", "8082")
	t.Setenv("INTERNAL_TLS_CERT_FILE", "/etc/tls/server.crt")
	t.Setenv("INTERNAL_TLS_KEY_FILE", "/etc/tls/server.key")
	t.Setenv("INTERNAL_TLS_CA_FILE", "/etc/tls/ca.crt")
	t.Setenv("API_RATE_LIMIT_RPS", "50")
	t.Setenv("API_RATE_LIMIT_BURST", "100")
	t.Setenv("API_RATE_LIMIT_MAX_CLIENTS", "5000")
	t.Setenv("KAFKA_BROKERS", " kafka-1:9092, kafka-2:9093 , ")
	t.Setenv("STORAGE_WINDOW_SIZE", "10m")
	t.Setenv("STORAGE_BUCKET_SIZE", "2s")
	t.Setenv("STORAGE_CACHE_TTL", "250ms")
	t.Setenv("STORAGE_STOPLIST_FILE", "/tmp/stoplist.json")
	t.Setenv("STORAGE_MAX_QUERY_LENGTH", "128")
	t.Setenv("STORAGE_MAX_UNIQUE_QUERIES", "5000")
	t.Setenv("STORAGE_SHARDS", "8")
	t.Setenv("REDIS_URL", "rediss://redis.internal:6380/1")
	t.Setenv("REDIS_KEY_PREFIX", "custom-prefix")
	t.Setenv("REDIS_STOPLIST_SYNC_INTERVAL", "250ms")
	t.Setenv("STORAGE_SNAPSHOT_INTERVAL", "3s")
	t.Setenv("STORAGE_SNAPSHOT_TTL", "2m")
	t.Setenv("REPLICA_ID", "replica-a")
	t.Setenv("ANTIBOT_CACHE_SIZE", "500")
	t.Setenv("ANTIBOT_MAX_TOKENS", "7")
	t.Setenv("ANTIBOT_REFILL_INTERVAL", "1500ms")
	t.Setenv("ANTIBOT_TTL", "10m")
	t.Setenv("CONSUMER_DEDUP_CACHE_SIZE", "2500")
	t.Setenv("CONSUMER_DEDUP_TTL", "30m")
	t.Setenv("KAFKA_DLQ_TOPIC", "custom_dlq")
	t.Setenv("OTEL_SERVICE_NAME", "trending-test")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4318")
	t.Setenv("OTEL_TRACES_SAMPLE_RATIO", "0.25")

	cfg := Load()

	assert.Equal(t, "9090", cfg.Server.Port)
	assert.Equal(t, "secret-token", cfg.Server.APIToken)
	assert.Equal(t, "old-token", cfg.Server.APITokenPrevious)
	assert.Equal(t, "read-token", cfg.Server.APIReadToken)
	assert.Equal(t, "old-read-token", cfg.Server.APIReadTokenPrevious)
	assert.Equal(t, "https://widget.example", cfg.Server.CORSAllowedOrigin)
	assert.Equal(t, "debug", cfg.Server.LogLevel)
	assert.True(t, cfg.Server.EnablePprof)
	assert.Equal(t, []string{"http://app-a:8080", "http://app-b:8080/"}, cfg.Server.PeerURLs)
	assert.Equal(t, "internal-secret", cfg.Server.InternalToken)
	assert.Equal(t, 750*time.Millisecond, cfg.Server.MergeTimeout)
	assert.Equal(t, "8082", cfg.Server.InternalPort)
	assert.Equal(t, "/etc/tls/server.crt", cfg.Server.InternalTLSCertFile)
	assert.Equal(t, "/etc/tls/server.key", cfg.Server.InternalTLSKeyFile)
	assert.Equal(t, "/etc/tls/ca.crt", cfg.Server.InternalTLSClientCA)
	assert.Equal(t, 50.0, cfg.Server.RateLimitRPS)
	assert.Equal(t, 100, cfg.Server.RateLimitBurst)
	assert.Equal(t, 5000, cfg.Server.RateLimitMaxClients)
	assert.Equal(t, []string{"kafka-1:9092", "kafka-2:9093"}, cfg.Kafka.Brokers)
	assert.Equal(t, 10*time.Minute, cfg.Storage.WindowSize)
	assert.Equal(t, 2*time.Second, cfg.Storage.BucketSize)
	assert.Equal(t, 250*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Equal(t, "/tmp/stoplist.json", cfg.Storage.StopListFile)
	assert.Equal(t, 128, cfg.Storage.MaxQueryLength)
	assert.Equal(t, 5000, cfg.Storage.MaxUniqueQueries)
	assert.Equal(t, 8, cfg.Storage.Shards)
	assert.Equal(t, "rediss://redis.internal:6380/1", cfg.Storage.RedisURL)
	assert.Equal(t, "custom-prefix", cfg.Storage.RedisKeyPrefix)
	assert.Equal(t, 250*time.Millisecond, cfg.Storage.RedisStopListSyncInterval)
	assert.Equal(t, 3*time.Second, cfg.Storage.SnapshotInterval)
	assert.Equal(t, 2*time.Minute, cfg.Storage.SnapshotTTL)
	assert.Equal(t, "replica-a", cfg.Storage.ReplicaID)
	assert.Equal(t, 500, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 7, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 1500*time.Millisecond, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 10*time.Minute, cfg.Storage.AntiBot.TTL)
	assert.Equal(t, 2500, cfg.Kafka.DedupCacheSize)
	assert.Equal(t, 30*time.Minute, cfg.Kafka.DedupTTL)
	assert.Equal(t, "custom_dlq", cfg.Kafka.DLQTopic)
	assert.Equal(t, "trending-test", cfg.Observability.ServiceName)
	assert.Equal(t, "http://otel-collector:4318", cfg.Observability.TracingEndpoint)
	assert.Equal(t, 0.25, cfg.Observability.TracingSampleRatio)
	require.NoError(t, cfg.Validate())
}

func TestLoad_InvalidEnvFallsBackToDefaults(t *testing.T) {
	t.Setenv("LOG_LEVEL", "")
	t.Setenv("ENABLE_PPROF", "maybe")
	t.Setenv("PEER_URLS", " , , ")
	t.Setenv("MERGE_TIMEOUT", "not-a-duration")
	t.Setenv("KAFKA_BROKERS", " , , ")
	t.Setenv("STORAGE_WINDOW_SIZE", "not-a-duration")
	t.Setenv("STORAGE_BUCKET_SIZE", "0s")
	t.Setenv("STORAGE_CACHE_TTL", "not-a-duration")
	t.Setenv("STORAGE_MAX_QUERY_LENGTH", "0")
	t.Setenv("STORAGE_MAX_UNIQUE_QUERIES", "-1")
	t.Setenv("STORAGE_SHARDS", "0")
	t.Setenv("REDIS_KEY_PREFIX", "   ")
	t.Setenv("REDIS_STOPLIST_SYNC_INTERVAL", "not-a-duration")
	t.Setenv("STORAGE_SNAPSHOT_INTERVAL", "not-a-duration")
	t.Setenv("STORAGE_SNAPSHOT_TTL", "0s")
	t.Setenv("REPLICA_ID", "   ")
	t.Setenv("ANTIBOT_CACHE_SIZE", "-5")
	t.Setenv("ANTIBOT_MAX_TOKENS", "abc")
	t.Setenv("ANTIBOT_REFILL_INTERVAL", "0s")
	t.Setenv("ANTIBOT_TTL", "-1m")
	t.Setenv("CONSUMER_DEDUP_CACHE_SIZE", "-10")
	t.Setenv("CONSUMER_DEDUP_TTL", "not-a-duration")
	t.Setenv("OTEL_TRACES_SAMPLE_RATIO", "not-a-float")

	cfg := Load()

	assert.Equal(t, "info", cfg.Server.LogLevel)
	assert.False(t, cfg.Server.EnablePprof)
	assert.Empty(t, cfg.Server.PeerURLs)
	assert.Equal(t, 2*time.Second, cfg.Server.MergeTimeout)
	assert.Equal(t, "8081", cfg.Server.InternalPort)
	assert.Zero(t, cfg.Server.RateLimitRPS)
	assert.Equal(t, 200, cfg.Server.RateLimitBurst)
	assert.Equal(t, 10000, cfg.Server.RateLimitMaxClients)
	assert.Equal(t, []string{"localhost:9092"}, cfg.Kafka.Brokers)
	assert.Equal(t, 5*time.Minute, cfg.Storage.WindowSize)
	assert.Equal(t, time.Second, cfg.Storage.BucketSize)
	assert.Equal(t, 500*time.Millisecond, cfg.Storage.CacheTTL)
	assert.Equal(t, 256, cfg.Storage.MaxQueryLength)
	assert.Equal(t, 100000, cfg.Storage.MaxUniqueQueries)
	assert.Equal(t, 1, cfg.Storage.Shards)
	assert.Equal(t, "trending-topk", cfg.Storage.RedisKeyPrefix)
	assert.Equal(t, time.Second, cfg.Storage.RedisStopListSyncInterval)
	assert.Equal(t, 10*time.Second, cfg.Storage.SnapshotInterval)
	assert.Equal(t, 15*time.Minute, cfg.Storage.SnapshotTTL)
	assert.NotEmpty(t, cfg.Storage.ReplicaID)
	assert.Equal(t, 100000, cfg.Storage.AntiBot.CacheSize)
	assert.Equal(t, 3, cfg.Storage.AntiBot.MaxTokens)
	assert.Equal(t, 2*time.Second, cfg.Storage.AntiBot.RefillInterval)
	assert.Equal(t, 5*time.Minute, cfg.Storage.AntiBot.TTL)
	assert.Equal(t, 100000, cfg.Kafka.DedupCacheSize)
	assert.Equal(t, time.Hour, cfg.Kafka.DedupTTL)
	assert.Equal(t, "search_events_dlq", cfg.Kafka.DLQTopic)
	assert.Equal(t, 1.0, cfg.Observability.TracingSampleRatio)
	assert.Empty(t, cfg.Observability.TracingEndpoint)
	require.NoError(t, cfg.Validate())
}

func TestLoad_InvalidTracingEndpointIsRejectedByValidate(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "ftp://wrong")

	cfg := Load()

	assert.Equal(t, "ftp://wrong", cfg.Observability.TracingEndpoint)
	assert.Error(t, cfg.Validate(), "некорректный OTLP endpoint должен отклоняться валидацией")
}

func TestLoad_EmptyEnvValuesForNewServerSettings(t *testing.T) {
	t.Setenv("LOG_LEVEL", "warn")
	t.Setenv("CORS_ALLOWED_ORIGIN", "")
	t.Setenv("ENABLE_PPROF", "on")
	t.Setenv("OTEL_TRACES_SAMPLE_RATIO", "0")

	cfg := Load()

	assert.Equal(t, "warn", cfg.Server.LogLevel)
	assert.Empty(t, cfg.Server.CORSAllowedOrigin, "явно пустой origin выключает CORS")
	assert.True(t, cfg.Server.EnablePprof)
	assert.Equal(t, 0.0, cfg.Observability.TracingSampleRatio)
	require.NoError(t, cfg.Validate())
}

func TestConfig_ValidateRejectsInconsistentValues(t *testing.T) {
	valid := func() *Config {
		return &Config{
			Server: ServerConfig{
				Port:                "8080",
				CORSAllowedOrigin:   "*",
				LogLevel:            "info",
				MergeTimeout:        2 * time.Second,
				RateLimitBurst:      200,
				RateLimitMaxClients: 10000,
			},
			Kafka: KafkaConfig{
				Brokers:        []string{"localhost:9092", "kafka-2:9093"},
				Topic:          "search_events",
				GroupID:        "trending_service",
				DedupCacheSize: 1000,
				DedupTTL:       time.Hour,
				DLQTopic:       "search_events_dlq",
			},
			Storage: StorageConfig{
				WindowSize:                5 * time.Minute,
				BucketSize:                time.Second,
				CacheTTL:                  500 * time.Millisecond,
				MaxQueryLength:            256,
				MaxUniqueQueries:          100000,
				Shards:                    1,
				RedisKeyPrefix:            "trending-topk",
				RedisStopListSyncInterval: time.Second,
				SnapshotInterval:          10 * time.Second,
				SnapshotTTL:               15 * time.Minute,
				ReplicaID:                 "replica-test",
				AntiBot:                   AntiBotConfig{CacheSize: 100, MaxTokens: 3, RefillInterval: time.Second, TTL: time.Minute},
			},
			Observability: ObservabilityConfig{
				ServiceName:        "trending-topk",
				TracingSampleRatio: 1.0,
			},
		}
	}

	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"empty port", func(c *Config) { c.Server.Port = "" }},
		{"non-numeric port", func(c *Config) { c.Server.Port = "http" }},
		{"port out of range", func(c *Config) { c.Server.Port = "70000" }},
		{"unknown log level", func(c *Config) { c.Server.LogLevel = "verbose" }},
		{"empty kafka topic", func(c *Config) { c.Kafka.Topic = "" }},
		{"blank kafka topic", func(c *Config) { c.Kafka.Topic = "  " }},
		{"kafka topic with spaces", func(c *Config) { c.Kafka.Topic = " search_events " }},
		{"empty kafka group", func(c *Config) { c.Kafka.GroupID = "" }},
		{"blank kafka group", func(c *Config) { c.Kafka.GroupID = "  " }},
		{"kafka group with spaces", func(c *Config) { c.Kafka.GroupID = " trending_service " }},
		{"dlq equals source topic", func(c *Config) { c.Kafka.DLQTopic = c.Kafka.Topic }},
		{"zero merge timeout", func(c *Config) { c.Server.MergeTimeout = 0 }},
		{"invalid peer scheme", func(c *Config) { c.Server.PeerURLs = []string{"grpc://app-a:8080"} }},
		{"peer without host", func(c *Config) { c.Server.PeerURLs = []string{"http://"} }},
		{"blank peer", func(c *Config) { c.Server.PeerURLs = []string{" "} }},
		{"empty brokers", func(c *Config) { c.Kafka.Brokers = nil }},
		{"blank broker", func(c *Config) { c.Kafka.Brokers = []string{"localhost:9092", " "} }},
		{"broker without port", func(c *Config) { c.Kafka.Brokers = []string{"kafka"} }},
		{"broker without host", func(c *Config) { c.Kafka.Brokers = []string{":9092"} }},
		{"broker non-numeric port", func(c *Config) { c.Kafka.Brokers = []string{"kafka:abc"} }},
		{"broker port out of range", func(c *Config) { c.Kafka.Brokers = []string{"kafka:70000"} }},
		{"zero dedup cache", func(c *Config) { c.Kafka.DedupCacheSize = 0 }},
		{"zero dedup ttl", func(c *Config) { c.Kafka.DedupTTL = 0 }},
		{"whitespace dlq topic", func(c *Config) { c.Kafka.DLQTopic = " search_events_dlq " }},
		{"bucket below second", func(c *Config) { c.Storage.BucketSize = 500 * time.Millisecond }},
		{"bucket fractional seconds", func(c *Config) { c.Storage.BucketSize = 1500 * time.Millisecond }},
		{"window smaller than bucket", func(c *Config) { c.Storage.WindowSize = 500 * time.Millisecond }},
		{"window not divisible", func(c *Config) { c.Storage.WindowSize = 5*time.Second + 500*time.Millisecond }},
		{"zero cache ttl", func(c *Config) { c.Storage.CacheTTL = 0 }},
		{"zero max query length", func(c *Config) { c.Storage.MaxQueryLength = 0 }},
		{"zero max unique queries", func(c *Config) { c.Storage.MaxUniqueQueries = 0 }},
		{"zero shards", func(c *Config) { c.Storage.Shards = 0 }},
		{"too many shards", func(c *Config) { c.Storage.Shards = 65 }},
		{"invalid redis scheme", func(c *Config) {
			c.Storage.RedisURL = "http://redis:6379/0"
			c.Storage.RedisKeyPrefix = "trending-topk"
			c.Storage.RedisStopListSyncInterval = time.Second
		}},
		{"redis url without host", func(c *Config) {
			c.Storage.RedisURL = "redis://"
			c.Storage.RedisKeyPrefix = "trending-topk"
			c.Storage.RedisStopListSyncInterval = time.Second
		}},
		{"redis empty key prefix", func(c *Config) {
			c.Storage.RedisURL = "redis://redis:6379/0"
			c.Storage.RedisKeyPrefix = " "
			c.Storage.RedisStopListSyncInterval = time.Second
		}},
		{"redis zero stoplist sync", func(c *Config) {
			c.Storage.RedisURL = "redis://redis:6379/0"
			c.Storage.RedisKeyPrefix = "trending-topk"
			c.Storage.RedisStopListSyncInterval = 0
		}},
		{"zero anti-bot max tokens", func(c *Config) { c.Storage.AntiBot.MaxTokens = 0 }},
		{"empty otel service name", func(c *Config) { c.Observability.ServiceName = " " }},
		{"invalid otel endpoint scheme", func(c *Config) { c.Observability.TracingEndpoint = "grpc://collector:4317" }},
		{"invalid otel endpoint without host", func(c *Config) { c.Observability.TracingEndpoint = "http://" }},
		{"otel sample ratio above one", func(c *Config) { c.Observability.TracingSampleRatio = 1.1 }},
		{"otel sample ratio below zero", func(c *Config) { c.Observability.TracingSampleRatio = -0.1 }},
		{"snapshot interval too small", func(c *Config) { c.Storage.SnapshotInterval = 500 * time.Millisecond }},
		{"snapshot interval negative", func(c *Config) { c.Storage.SnapshotInterval = -time.Second }},
		{"snapshot ttl not greater than interval", func(c *Config) { c.Storage.SnapshotTTL = 10 * time.Second }},
		{"empty replica id", func(c *Config) { c.Storage.ReplicaID = "  " }},
		{"internal port equals public", func(c *Config) { c.Server.InternalPort = "8080" }},
		{"internal port invalid", func(c *Config) { c.Server.InternalPort = "0" }},
		{"internal tls cert without key", func(c *Config) { c.Server.InternalTLSCertFile = "/tmp/cert" }},
		{"internal tls without internal port", func(c *Config) {
			c.Server.InternalPort = ""
			c.Server.InternalTLSCertFile = "/tmp/cert"
			c.Server.InternalTLSKeyFile = "/tmp/key"
		}},
		{"internal mtls ca without tls", func(c *Config) { c.Server.InternalTLSClientCA = "/tmp/ca" }},
		{"negative rate limit", func(c *Config) { c.Server.RateLimitRPS = -1 }},
		{"zero rate limit burst", func(c *Config) { c.Server.RateLimitBurst = 0 }},
		{"zero rate limit max clients", func(c *Config) { c.Server.RateLimitMaxClients = 0 }},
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
