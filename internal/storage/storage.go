package storage

import (
	"time"

	"github.com/GuruProger/trending-topk/internal/models"
)

// StopListStore определяет контракт стоп-листа.
// Реализации могут быть локальными (in-memory + JSON-файл) или разделяемыми (Redis).
type StopListStore interface {
	IsBlocked(word string) bool
	GetAll() []string
	Add(word string) error
	Remove(word string) error
}

// AntiBotLimiter определяет контракт анти-бота.
// Реализации могут быть локальными (Token Bucket + LRU) или разделяемыми (Redis).
type AntiBotLimiter interface {
	Allow(userID, query string) bool
	Stats() (total, blocked int64)
}

// QueryCount — пара query/количество, используемая при слиянии top-K между шардами.
type QueryCount struct {
	Query string `json:"query"`
	Count int    `json:"count"`
}

// TrendingStorage определяет контракт для хранилища.
type TrendingStorage interface {
	Add(event models.SearchEvent)
	GetTop(limit int) []string
	// GetTopEntries возвращает top-K вместе со счётчиками — нужно merge-слою шардов.
	GetTopEntries(limit int) []QueryCount
	// GetStopList возвращает стоп-лист, управляемый через API.
	GetStopList() StopListStore
}

// AntiBotConfig задает параметры Token Bucket и LRU-кэша анти-бота.
type AntiBotConfig struct {
	CacheSize      int
	MaxTokens      int
	RefillInterval time.Duration
	TTL            time.Duration
}

// Dependencies задает разделяемые реализации стоп-листа и анти-бота.
// nil-поля означают, что будет создана локальная реализация.
type Dependencies struct {
	StopList StopListStore
	AntiBot  AntiBotLimiter
}

// Options задает настраиваемые параметры хранилища.
type Options struct {
	CacheTTL         time.Duration
	StopListFile     string
	MaxQueryLength   int
	MaxUniqueQueries int
	// Shards — количество in-process шардов с маршрутизацией по hash(query).
	// 1 (или 0) — одно кольцо без merge-слоя.
	Shards  int
	AntiBot AntiBotConfig
}

// DefaultOptions возвращает параметры по умолчанию.
func DefaultOptions() Options {
	return Options{
		CacheTTL:         500 * time.Millisecond,
		MaxQueryLength:   256,
		MaxUniqueQueries: 100000,
		Shards:           1,
		AntiBot: AntiBotConfig{
			CacheSize:      100000,
			MaxTokens:      3,
			RefillInterval: 2 * time.Second,
			TTL:            5 * time.Minute,
		},
	}
}

// NewStorage создает экземпляр хранилища с заданными параметрами окна и опциями.
// При Shards > 1 события маршрутизируются по hash(query) в отдельные кольца,
// а топ собирается k-way merge по локальным top-K.
func NewStorage(windowSize, bucketSize time.Duration, opts Options) TrendingStorage {
	return NewStorageWithDependencies(windowSize, bucketSize, opts, Dependencies{})
}

// NewStorageWithDependencies создает хранилище с явно заданными разделяемыми
// стоп-листом и анти-ботом. Одна и та же реализация используется всеми шардами.
func NewStorageWithDependencies(windowSize, bucketSize time.Duration, opts Options, deps Dependencies) TrendingStorage {
	if opts.Shards <= 1 {
		return newRingBufferStorage(windowSize, bucketSize, opts, deps, true)
	}
	return newShardedStorage(opts.Shards, windowSize, bucketSize, opts, deps)
}
