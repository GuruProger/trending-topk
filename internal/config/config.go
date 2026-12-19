package config

import (
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Server        ServerConfig
	Kafka         KafkaConfig
	Storage       StorageConfig
	Observability ObservabilityConfig
}

type ServerConfig struct {
	Port                 string
	APIToken             string        // Если задан, требуется для изменения стоп-листа (Bearer)
	APITokenPrevious     string        // Предыдущий write-токен на время ротации; принимается наравне с APIToken
	APIReadToken         string        // Если задан, GET стоп-листа требует Bearer read- или write-токен
	APIReadTokenPrevious string        // Предыдущий read-токен на время ротации
	CORSAllowedOrigin    string        // Origin (или список через запятую, или *); пусто — CORS выключен
	LogLevel             string        // debug | info | warn | error
	EnablePprof          bool          // Включает /debug/pprof/* (только для отладки/профилирования)
	PeerURLs             []string      // Базовые URL остальных реплик для сетевого merge top-K
	InternalToken        string        // Bearer-токен для /internal/top и запросов к пирам; пусто — без авторизации
	MergeTimeout         time.Duration // Таймаут одного сетевого merge top-K
	InternalPort         string        // Отдельный порт internal-listener (/internal/top); пусто — выключен
	InternalTLSCertFile  string        // TLS-сертификат internal-listener (PEM); пусто — HTTP
	InternalTLSKeyFile   string        // TLS-ключ internal-listener (PEM)
	InternalTLSClientCA  string        // CA для mTLS-клиентов internal-listener; пусто — без клиентских сертификатов
	RateLimitRPS         float64       // Лимит запросов/с на клиента для /api/v1/*; 0 — выключен
	RateLimitBurst       int           // Размер burst для rate limiter
	RateLimitMaxClients  int           // Максимум ключей (клиентов) в rate limiter
}

type KafkaConfig struct {
	Brokers        []string
	Topic          string
	GroupID        string
	StartOffset    int64
	DedupCacheSize int           // Максимум event_id в локальном LRU-кэше дедупликации
	DedupTTL       time.Duration // TTL event_id в Redis-дедупликации (при REDIS_URL)
	DLQTopic       string        // Dead-letter topic для poison-сообщений; пусто — DLQ выключен
}

type StorageConfig struct {
	WindowSize                time.Duration // Размер скользящего окна (5 минут)
	BucketSize                time.Duration // Дискретизация окна для оптимизации памяти
	CacheTTL                  time.Duration // Время жизни кэша топа
	StopListFile              string        // Путь к файлу стоп-листа; пусто — только in-memory
	MaxQueryLength            int           // Максимальная длина query в байтах
	MaxUniqueQueries          int           // Максимум уникальных query на шард
	Shards                    int           // Количество in-process шардов по hash(query)
	RedisURL                  string        // redis(s)://...; пусто — локальные стоп-лист и анти-бот
	RedisKeyPrefix            string        // Префикс ключей Redis
	RedisStopListSyncInterval time.Duration // Период обновления локального снапшота стоп-листа из Redis
	SnapshotInterval          time.Duration // Период сохранения снапшота окна в Redis; 0 — выключено
	SnapshotTTL               time.Duration // TTL снапшота окна в Redis
	ReplicaID                 string        // Идентификатор реплики для ключа снапшота (REPLICA_ID)
	AntiBot                   AntiBotConfig
}

type AntiBotConfig struct {
	CacheSize      int           // Максимум отслеживаемых пар (user_id, query)
	MaxTokens      int           // Размер корзины токенов на пару
	RefillInterval time.Duration // Интервал восстановления одного токена
	TTL            time.Duration // Время жизни записи в LRU-кэше
}

type ObservabilityConfig struct {
	ServiceName        string  // Имя сервиса для OpenTelemetry resource
	TracingEndpoint    string  // OTLP HTTP endpoint; пусто — трейсинг выключен
	TracingSampleRatio float64 // Доля сэмплируемых трейсов (0..1)
}

// Load читает конфигурацию из env.
func Load() *Config {
	return &Config{
		Server: ServerConfig{
			Port:                 getEnv("SERVER_PORT", "8080"),
			APIToken:             getEnv("API_TOKEN", ""),
			APITokenPrevious:     getEnv("API_TOKEN_PREVIOUS", ""),
			APIReadToken:         getEnv("API_READ_TOKEN", ""),
			APIReadTokenPrevious: getEnv("API_READ_TOKEN_PREVIOUS", ""),
			CORSAllowedOrigin:    getEnv("CORS_ALLOWED_ORIGIN", "*"),
			LogLevel:             getEnvNonEmpty("LOG_LEVEL", "info"),
			EnablePprof:          getEnvBool("ENABLE_PPROF", false),
			PeerURLs:             getEnvCSV("PEER_URLS", nil),
			InternalToken:        getEnv("INTERNAL_TOKEN", ""),
			MergeTimeout:         getEnvDuration("MERGE_TIMEOUT", 2*time.Second),
			InternalPort:         getEnv("INTERNAL_PORT", "8081"),
			InternalTLSCertFile:  getEnv("INTERNAL_TLS_CERT_FILE", ""),
			InternalTLSKeyFile:   getEnv("INTERNAL_TLS_KEY_FILE", ""),
			InternalTLSClientCA:  getEnv("INTERNAL_TLS_CA_FILE", ""),
			RateLimitRPS:         getEnvFloatUnbounded("API_RATE_LIMIT_RPS", 0),
			RateLimitBurst:       getEnvInt("API_RATE_LIMIT_BURST", 200),
			RateLimitMaxClients:  getEnvInt("API_RATE_LIMIT_MAX_CLIENTS", 10000),
		},
		Kafka: KafkaConfig{
			Brokers: getEnvCSV("KAFKA_BROKERS", []string{"localhost:9092"}),
			Topic:   getEnv("KAFKA_TOPIC", "search_events"),
			GroupID: getEnv("KAFKA_GROUP_ID", "trending_service"),
			// kafka.FirstOffset == -2: читать с начала топика, если у группы нет сохраненного offset.
			// В kafka-go -1 — это LastOffset (только новые сообщения).
			StartOffset:    -2,
			DedupCacheSize: getEnvInt("CONSUMER_DEDUP_CACHE_SIZE", 100000),
			DedupTTL:       getEnvDuration("CONSUMER_DEDUP_TTL", time.Hour),
			DLQTopic:       getEnv("KAFKA_DLQ_TOPIC", "search_events_dlq"),
		},
		Storage: StorageConfig{
			WindowSize:                getEnvDuration("STORAGE_WINDOW_SIZE", 5*time.Minute),
			BucketSize:                getEnvDuration("STORAGE_BUCKET_SIZE", time.Second),
			CacheTTL:                  getEnvDuration("STORAGE_CACHE_TTL", 500*time.Millisecond),
			StopListFile:              getEnv("STORAGE_STOPLIST_FILE", ""),
			MaxQueryLength:            getEnvInt("STORAGE_MAX_QUERY_LENGTH", 256),
			MaxUniqueQueries:          getEnvInt("STORAGE_MAX_UNIQUE_QUERIES", 100000),
			Shards:                    getEnvInt("STORAGE_SHARDS", 1),
			RedisURL:                  getEnv("REDIS_URL", ""),
			RedisKeyPrefix:            getEnvNonEmpty("REDIS_KEY_PREFIX", "trending-topk"),
			RedisStopListSyncInterval: getEnvDuration("REDIS_STOPLIST_SYNC_INTERVAL", time.Second),
			SnapshotInterval:          getEnvDuration("STORAGE_SNAPSHOT_INTERVAL", 10*time.Second),
			SnapshotTTL:               getEnvDuration("STORAGE_SNAPSHOT_TTL", 15*time.Minute),
			ReplicaID:                 getEnvNonEmpty("REPLICA_ID", defaultReplicaID()),
			AntiBot: AntiBotConfig{
				CacheSize:      getEnvInt("ANTIBOT_CACHE_SIZE", 100000),
				MaxTokens:      getEnvInt("ANTIBOT_MAX_TOKENS", 3),
				RefillInterval: getEnvDuration("ANTIBOT_REFILL_INTERVAL", 2*time.Second),
				TTL:            getEnvDuration("ANTIBOT_TTL", 5*time.Minute),
			},
		},
		Observability: ObservabilityConfig{
			ServiceName:        getEnvNonEmpty("OTEL_SERVICE_NAME", "trending-topk"),
			TracingEndpoint:    getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
			TracingSampleRatio: getEnvFloat("OTEL_TRACES_SAMPLE_RATIO", 1.0),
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
	switch strings.ToLower(strings.TrimSpace(c.Server.LogLevel)) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log level must be debug, info, warn or error, got %q", c.Server.LogLevel)
	}
	if c.Server.MergeTimeout <= 0 {
		return fmt.Errorf("merge timeout must be positive, got %s", c.Server.MergeTimeout)
	}
	if c.Server.InternalPort != "" {
		internalPort, err := strconv.Atoi(strings.TrimSpace(c.Server.InternalPort))
		if err != nil || internalPort < 1 || internalPort > 65535 {
			return fmt.Errorf("internal port must be a number in 1..65535 or empty, got %q", c.Server.InternalPort)
		}
		if strconv.Itoa(internalPort) == strings.TrimSpace(c.Server.Port) {
			return fmt.Errorf("internal port must differ from server port %q", c.Server.Port)
		}
	}
	if (c.Server.InternalTLSCertFile == "") != (c.Server.InternalTLSKeyFile == "") {
		return fmt.Errorf("internal TLS cert and key must be set together")
	}
	if (c.Server.InternalTLSCertFile != "" || c.Server.InternalTLSKeyFile != "") && c.Server.InternalPort == "" {
		return fmt.Errorf("internal TLS requires internal port")
	}
	if c.Server.InternalTLSClientCA != "" && c.Server.InternalTLSCertFile == "" {
		return fmt.Errorf("internal mTLS client CA requires TLS cert and key")
	}
	if c.Server.RateLimitRPS < 0 {
		return fmt.Errorf("rate limit RPS must not be negative, got %v", c.Server.RateLimitRPS)
	}
	if c.Server.RateLimitBurst <= 0 {
		return fmt.Errorf("rate limit burst must be positive")
	}
	if c.Server.RateLimitMaxClients <= 0 {
		return fmt.Errorf("rate limit max clients must be positive")
	}
	for _, raw := range c.Server.PeerURLs {
		peer := strings.TrimSpace(raw)
		u, err := url.Parse(peer)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("peer URL must be http(s)://host[:port], got %q", raw)
		}
	}
	if strings.TrimSpace(c.Kafka.Topic) == "" {
		return fmt.Errorf("kafka topic must not be empty")
	}
	if strings.TrimSpace(c.Kafka.Topic) != c.Kafka.Topic {
		return fmt.Errorf("kafka topic must not contain surrounding whitespace, got %q", c.Kafka.Topic)
	}
	if strings.TrimSpace(c.Kafka.GroupID) == "" {
		return fmt.Errorf("kafka group id must not be empty")
	}
	if strings.TrimSpace(c.Kafka.GroupID) != c.Kafka.GroupID {
		return fmt.Errorf("kafka group id must not contain surrounding whitespace, got %q", c.Kafka.GroupID)
	}
	if len(c.Kafka.Brokers) == 0 {
		return fmt.Errorf("kafka brokers must not be empty")
	}
	for _, broker := range c.Kafka.Brokers {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			return fmt.Errorf("kafka brokers must not contain empty values")
		}
		host, portStr, err := net.SplitHostPort(broker)
		if err != nil || strings.TrimSpace(host) == "" {
			return fmt.Errorf("kafka broker must be host:port, got %q", broker)
		}
		brokerPort, err := strconv.Atoi(portStr)
		if err != nil || brokerPort < 1 || brokerPort > 65535 {
			return fmt.Errorf("kafka broker port must be in 1..65535, got %q", broker)
		}
	}
	if c.Kafka.DedupCacheSize <= 0 {
		return fmt.Errorf("consumer dedup cache size must be positive")
	}
	if c.Kafka.DedupTTL <= 0 {
		return fmt.Errorf("consumer dedup TTL must be positive")
	}
	if c.Kafka.DLQTopic != "" && strings.TrimSpace(c.Kafka.DLQTopic) != c.Kafka.DLQTopic {
		return fmt.Errorf("kafka DLQ topic must not contain surrounding whitespace, got %q", c.Kafka.DLQTopic)
	}
	if c.Kafka.DLQTopic != "" && c.Kafka.DLQTopic == c.Kafka.Topic {
		return fmt.Errorf("kafka DLQ topic must differ from source topic %q", c.Kafka.Topic)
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
	if c.Storage.MaxQueryLength <= 0 {
		return fmt.Errorf("storage max query length must be positive")
	}
	if c.Storage.MaxUniqueQueries <= 0 {
		return fmt.Errorf("storage max unique queries must be positive")
	}
	if c.Storage.Shards < 1 || c.Storage.Shards > 64 {
		return fmt.Errorf("storage shards must be in 1..64, got %d", c.Storage.Shards)
	}
	if c.Storage.RedisURL != "" {
		u, err := url.Parse(c.Storage.RedisURL)
		if err != nil || (u.Scheme != "redis" && u.Scheme != "rediss") || u.Host == "" {
			return fmt.Errorf("storage redis URL must be redis(s)://host[:port][/db], got %q", c.Storage.RedisURL)
		}
		if strings.TrimSpace(c.Storage.RedisKeyPrefix) == "" {
			return fmt.Errorf("storage redis key prefix must not be empty")
		}
		if c.Storage.RedisStopListSyncInterval <= 0 {
			return fmt.Errorf("storage redis stoplist sync interval must be positive")
		}
	}
	if c.Storage.SnapshotInterval < 0 {
		return fmt.Errorf("storage snapshot interval must not be negative, got %s", c.Storage.SnapshotInterval)
	}
	if c.Storage.SnapshotInterval > 0 && c.Storage.SnapshotInterval < time.Second {
		return fmt.Errorf("storage snapshot interval must be at least 1s, got %s", c.Storage.SnapshotInterval)
	}
	if c.Storage.SnapshotInterval > 0 && c.Storage.SnapshotTTL <= c.Storage.SnapshotInterval {
		return fmt.Errorf("storage snapshot TTL (%s) must be greater than interval (%s)", c.Storage.SnapshotTTL, c.Storage.SnapshotInterval)
	}
	if strings.TrimSpace(c.Storage.ReplicaID) == "" {
		return fmt.Errorf("storage replica id must not be empty")
	}
	if c.Storage.AntiBot.CacheSize <= 0 || c.Storage.AntiBot.MaxTokens <= 0 || c.Storage.AntiBot.RefillInterval <= 0 || c.Storage.AntiBot.TTL <= 0 {
		return fmt.Errorf("anti-bot parameters must be positive")
	}
	if strings.TrimSpace(c.Observability.ServiceName) == "" {
		return fmt.Errorf("otel service name must not be empty")
	}
	if c.Observability.TracingEndpoint != "" {
		u, err := url.Parse(c.Observability.TracingEndpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("otel tracing endpoint must be http(s) URL, got %q", c.Observability.TracingEndpoint)
		}
	}
	if c.Observability.TracingSampleRatio < 0 || c.Observability.TracingSampleRatio > 1 {
		return fmt.Errorf("otel tracing sample ratio must be in 0..1, got %v", c.Observability.TracingSampleRatio)
	}
	return nil
}

// defaultReplicaID возвращает hostname контейнера/хоста как идентификатор реплики.
func defaultReplicaID() string {
	hostname, err := os.Hostname()
	if err != nil || strings.TrimSpace(hostname) == "" {
		return "replica"
	}
	return hostname
}

func getEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return fallback
}

// getEnvNonEmpty возвращает fallback, если переменная не задана или содержит только пробелы.
func getEnvNonEmpty(key, fallback string) string {
	value, exists := os.LookupEnv(key)
	if !exists || strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}

// getEnvCSV читает список через запятую, обрезая пробелы и пропуская пустые элементы.
// Пустое значение или только разделители трактуются как ошибка формата и дают fallback.
func getEnvCSV(key string, fallback []string) []string {
	value, exists := os.LookupEnv(key)
	if !exists {
		return append([]string(nil), fallback...)
	}
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			result = append(result, part)
		}
	}
	if len(result) == 0 {
		return append([]string(nil), fallback...)
	}
	return result
}

func getEnvBool(key string, fallback bool) bool {
	value, exists := os.LookupEnv(key)
	if !exists {
		return fallback
	}
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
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

// getEnvFloatUnbounded читает неотрицательное число из env; при ошибке возвращает fallback.
func getEnvFloatUnbounded(key string, fallback float64) float64 {
	value, exists := os.LookupEnv(key)
	if !exists {
		return fallback
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < 0 {
		return fallback
	}
	return parsed
}

// getEnvFloat читает число из env в диапазоне 0..1; при ошибке возвращает fallback.
func getEnvFloat(key string, fallback float64) float64 {
	value, exists := os.LookupEnv(key)
	if !exists {
		return fallback
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < 0 || parsed > 1 {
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
