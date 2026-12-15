package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	Server  ServerConfig
	Kafka   KafkaConfig
	Storage StorageConfig
}

type ServerConfig struct {
	Port string
}

type KafkaConfig struct {
	Brokers     []string
	Topic       string
	GroupID     string
	StartOffset int64
}

type StorageConfig struct {
	WindowSize time.Duration // Размер скользящего окна (5 минут)
	BucketSize time.Duration // Дискретизация окна для оптимизации памяти
	CacheTTL   time.Duration // Время жизни кэша топа
	AntiBot    AntiBotConfig
}

type AntiBotConfig struct {
	CacheSize      int           // Максимум отслеживаемых пар (user_id, query)
	MaxTokens      int           // Размер корзины токенов на пару
	RefillInterval time.Duration // Интервал восстановления одного токена
	TTL            time.Duration // Время жизни записи в LRU-кэше
}

// Load читает конфигурацию из env.
func Load() *Config {
	return &Config{
		Server: ServerConfig{
			Port: getEnv("SERVER_PORT", "8080"),
		},
		Kafka: KafkaConfig{
			Brokers: []string{getEnv("KAFKA_BROKERS", "localhost:9092")},
			Topic:   getEnv("KAFKA_TOPIC", "search_events"),
			GroupID: getEnv("KAFKA_GROUP_ID", "trending_service"),
			// kafka.FirstOffset == -2: читать с начала топика, если у группы нет сохраненного offset.
			// В kafka-go -1 — это LastOffset (только новые сообщения).
			StartOffset: -2,
		},
		Storage: StorageConfig{
			WindowSize: 5 * time.Minute,
			// Разбиваем 5 минут на 300 бакетов по 1 секунде.
			BucketSize: 1 * time.Second,
			CacheTTL:   getEnvDuration("STORAGE_CACHE_TTL", 500*time.Millisecond),
			AntiBot: AntiBotConfig{
				CacheSize:      getEnvInt("ANTIBOT_CACHE_SIZE", 100000),
				MaxTokens:      getEnvInt("ANTIBOT_MAX_TOKENS", 3),
				RefillInterval: getEnvDuration("ANTIBOT_REFILL_INTERVAL", 2*time.Second),
				TTL:            getEnvDuration("ANTIBOT_TTL", 5*time.Minute),
			},
		},
	}
}

func getEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return fallback
}

// getEnvInt читает положительное целое из env, при ошибке возвращает fallback.
func getEnvInt(key string, fallback int) int {
	value, exists := os.LookupEnv(key)
	if !exists {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

// getEnvDuration читает положительную длительность (например, "2s") из env, при ошибке возвращает fallback.
func getEnvDuration(key string, fallback time.Duration) time.Duration {
	value, exists := os.LookupEnv(key)
	if !exists {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}
