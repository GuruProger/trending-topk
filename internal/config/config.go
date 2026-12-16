package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Server  ServerConfig
	Kafka   KafkaConfig
	Storage StorageConfig
}

type ServerConfig struct {
	Port     string
	APIToken string // Если задан, требуется для изменения стоп-листа (Bearer)
}

type KafkaConfig struct {
	Brokers        []string
	Topic          string
	GroupID        string
	StartOffset    int64
	DedupCacheSize int // Максимум event_id в LRU-кэше дедупликации
}

type StorageConfig struct {
	WindowSize   time.Duration // Размер скользящего окна (5 минут)
	BucketSize   time.Duration // Дискретизация окна для оптимизации памяти
	CacheTTL     time.Duration // Время жизни кэша топа
	StopListFile string        // Путь к файлу стоп-листа; пусто — только in-memory
	AntiBot      AntiBotConfig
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
			Port:     getEnv("SERVER_PORT", "8080"),
			APIToken: getEnv("API_TOKEN", ""),
		},
		Kafka: KafkaConfig{
			Brokers: []string{getEnv("KAFKA_BROKERS", "localhost:9092")},
			Topic:   getEnv("KAFKA_TOPIC", "search_events"),
			GroupID: getEnv("KAFKA_GROUP_ID", "trending_service"),
			// kafka.FirstOffset == -2: читать с начала топика, если у группы нет сохраненного offset.
			// В kafka-go -1 — это LastOffset (только новые сообщения).
			StartOffset:    -2,
			DedupCacheSize: getEnvInt("CONSUMER_DEDUP_CACHE_SIZE", 100000),
		},
		Storage: StorageConfig{
			WindowSize:   getEnvDuration("STORAGE_WINDOW_SIZE", 5*time.Minute),
			BucketSize:   getEnvDuration("STORAGE_BUCKET_SIZE", time.Second),
			CacheTTL:     getEnvDuration("STORAGE_CACHE_TTL", 500*time.Millisecond),
			StopListFile: getEnv("STORAGE_STOPLIST_FILE", ""),
			AntiBot: AntiBotConfig{
				CacheSize:      getEnvInt("ANTIBOT_CACHE_SIZE", 100000),
				MaxTokens:      getEnvInt("ANTIBOT_MAX_TOKENS", 3),
				RefillInterval: getEnvDuration("ANTIBOT_REFILL_INTERVAL", 2*time.Second),
				TTL:            getEnvDuration("ANTIBOT_TTL", 5*time.Minute),
			},
		},
	}
}

// Validate проверяет семантическую согласованность конфигурации.
// Синтаксически битые env-значения заменяются дефолтами в Load,
// сюда попадают только значения, которые разобрались, но несовместимы друг с другом.
func (c *Config) Validate() error {
	port, err := strconv.Atoi(strings.TrimSpace(c.Server.Port))
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("server port must be a number in 1..65535, got %q", c.Server.Port)
	}
	if len(c.Kafka.Brokers) == 0 {
		return fmt.Errorf("kafka brokers must not be empty")
	}
	for _, broker := range c.Kafka.Brokers {
		if strings.TrimSpace(broker) == "" {
			return fmt.Errorf("kafka brokers must not contain empty values")
		}
	}
	if c.Kafka.DedupCacheSize <= 0 {
		return fmt.Errorf("consumer dedup cache size must be positive")
	}
	if c.Storage.BucketSize < time.Second || c.Storage.BucketSize%time.Second != 0 {
		return fmt.Errorf("storage bucket size must be a whole number of seconds, got %s", c.Storage.BucketSize)
	}
	if c.Storage.WindowSize < c.Storage.BucketSize {
		return fmt.Errorf("storage window size (%s) must be >= bucket size (%s)", c.Storage.WindowSize, c.Storage.BucketSize)
	}
	if c.Storage.WindowSize%c.Storage.BucketSize != 0 {
		return fmt.Errorf("storage window size (%s) must be divisible by bucket size (%s)", c.Storage.WindowSize, c.Storage.BucketSize)
	}
	if c.Storage.CacheTTL <= 0 {
		return fmt.Errorf("storage cache TTL must be positive")
	}
	if c.Storage.AntiBot.CacheSize <= 0 || c.Storage.AntiBot.MaxTokens <= 0 || c.Storage.AntiBot.RefillInterval <= 0 || c.Storage.AntiBot.TTL <= 0 {
		return fmt.Errorf("anti-bot parameters must be positive")
	}
	return nil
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
