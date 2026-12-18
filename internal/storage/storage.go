package storage

import (
	"time"

	"github.com/GuruProger/trending-topk/internal/models"
)

// TrendingStorage определяет контракт для in-memory хранилища.
type TrendingStorage interface {
	Add(event models.SearchEvent)
	GetTop(limit int) []string
	// GetStopList возвращает стоп-лист, управляемый через API.
	GetStopList() *StopList
}

// AntiBotConfig задает параметры Token Bucket и LRU-кэша анти-бота.
type AntiBotConfig struct {
	CacheSize      int
	MaxTokens      int
	RefillInterval time.Duration
	TTL            time.Duration
}

// Options задает настраиваемые параметры хранилища.
type Options struct {
	CacheTTL         time.Duration
	StopListFile     string
	MaxQueryLength   int
	MaxUniqueQueries int
	AntiBot          AntiBotConfig
}

// DefaultOptions возвращает параметры по умолчанию.
func DefaultOptions() Options {
	return Options{
		CacheTTL:         500 * time.Millisecond,
		MaxQueryLength:   256,
		MaxUniqueQueries: 100000,
		AntiBot: AntiBotConfig{
			CacheSize:      100000,
			MaxTokens:      3,
			RefillInterval: 2 * time.Second,
			TTL:            5 * time.Minute,
		},
	}
}

// NewStorage создает экземпляр хранилища с заданными параметрами окна и опциями.
func NewStorage(windowSize, bucketSize time.Duration, opts Options) TrendingStorage {
	return NewRingBufferStorageWithOptions(windowSize, bucketSize, opts)
}
