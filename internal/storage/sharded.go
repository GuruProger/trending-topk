package storage

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
)

// ShardedStorage — in-process шардирование кольцевых буферов по hash(query).
//
// Каждый query всегда маршрутизируется в один и тот же шард, поэтому его счётчик
// целиком живёт в одном RingBufferStorage. GetTopEntries собирает локальные top-K
// всех шардов и делает k-way merge: глобальный top-K лежит в объединении локальных
// top-K, так как ни один query не размазан между шардами.
//
// Стоп-лист и анти-бот разделяются между шардами (одна реализация на процесс или
// внешний Redis), чтобы фильтрация была одинаковой независимо от шарда запроса.
type ShardedStorage struct {
	shards   []*RingBufferStorage
	stopList StopListStore

	gaugesMu sync.Mutex
}

// NewShardedStorage создает шардированное хранилище с локальными разделяемыми
// стоп-листом и анти-ботом.
func NewShardedStorage(shardCount int, windowSize, bucketSize time.Duration, opts Options) *ShardedStorage {
	return newShardedStorage(shardCount, windowSize, bucketSize, opts, Dependencies{})
}

func newShardedStorage(shardCount int, windowSize, bucketSize time.Duration, opts Options, deps Dependencies) *ShardedStorage {
	if shardCount < 1 {
		shardCount = 1
	}

	stopList := deps.StopList
	if stopList == nil {
		stopList = NewStopListWithFile(opts.StopListFile)
	}
	antiBot := deps.AntiBot
	if antiBot == nil {
		antiBot = NewAntiBotWithConfig(opts.AntiBot)
	}

	perShardOpts := opts
	perShardOpts.Shards = 1
	shards := make([]*RingBufferStorage, shardCount)
	for i := range shards {
		// emitGauges=false: глобальные gauge'и агрегируются в ShardedStorage.
		shards[i] = newRingBufferStorage(windowSize, bucketSize, perShardOpts, Dependencies{
			StopList: stopList,
			AntiBot:  antiBot,
		}, false)
	}

	s := &ShardedStorage{
		shards:   shards,
		stopList: stopList,
	}
	s.initGauges()
	return s
}

// shardIndex вычисляет индекс шарда по FNV-1a 64 от query.
// Инлайн-реализация без hash/fnv избегает аллокаций на горячем пути Add.
func shardIndex(query string, shardCount int) int {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(query); i++ {
		h ^= uint64(query[i])
		h *= prime64
	}
	return int(h % uint64(shardCount))
}

func (s *ShardedStorage) initGauges() {
	first := s.shards[0]
	metrics.StorageBucketCount.Set(float64(first.bucketCount))
	metrics.StorageWindowSeconds.Set(float64(first.bucketCount) * float64(first.bucketSeconds))
	// Лимит уникальных query действует на шард, поэтому совокупная ёмкость — shards × лимит.
	metrics.StorageMaxUniqueQueries.Set(float64(first.maxUniqueQueries * len(s.shards)))
	metrics.UniqueQueriesCount.Set(0)
	metrics.TotalEventsCount.Set(0)
}

func (s *ShardedStorage) refreshGauges() {
	s.gaugesMu.Lock()
	defer s.gaugesMu.Unlock()

	var unique, total int64
	for _, shard := range s.shards {
		u, t := shard.stats()
		unique += u
		total += t
	}
	metrics.UniqueQueriesCount.Set(float64(unique))
	metrics.TotalEventsCount.Set(float64(total))
}

// Add маршрутизирует событие в шард, владеющий hash(query).
func (s *ShardedStorage) Add(event models.SearchEvent) {
	s.shards[shardIndex(event.Query, len(s.shards))].Add(event)
	s.refreshGauges()
}

// GetTop возвращает отсортированный top-K query (без счётчиков).
func (s *ShardedStorage) GetTop(limit int) []string {
	entries := s.GetTopEntries(limit)
	result := make([]string, len(entries))
	for i := range entries {
		result[i] = entries[i].Query
	}
	return result
}

// GetTopEntries собирает локальные top-K каждого шарда и сливает их.
// Счётчики одинаковых query суммируются (защита от неконсистентного роутинга),
// сортировка — count desc, query asc; результат ограничен limit.
func (s *ShardedStorage) GetTopEntries(limit int) []QueryCount {
	if limit <= 0 {
		return []QueryCount{}
	}

	counts := make(map[string]int)
	for _, shard := range s.shards {
		for _, entry := range shard.GetTopEntries(limit) {
			counts[entry.Query] += entry.Count
		}
	}
	// Чтение шарда может вытеснить устаревшие бакеты и изменить его атомарные
	// счётчики, поэтому обновляем агрегированные gauge'и и после чтения.
	s.refreshGauges()

	entries := make([]QueryCount, 0, len(counts))
	for query, count := range counts {
		entries = append(entries, QueryCount{Query: query, Count: count})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Count != entries[j].Count {
			return entries[i].Count > entries[j].Count
		}
		return entries[i].Query < entries[j].Query
	})
	if len(entries) > limit {
		entries = entries[:limit]
	}
	return entries
}

// GetStopList возвращает общий для всех шардов стоп-лист.
func (s *ShardedStorage) GetStopList() StopListStore {
	return s.stopList
}

// Ready проверяет доступность внешних зависимостей (Redis) для /ready.
// В локальном режиме зависимостей нет — всегда готов.
func (s *ShardedStorage) Ready(ctx context.Context) error {
	if p, ok := s.stopList.(interface{ Ping(context.Context) error }); ok {
		return p.Ping(ctx)
	}
	return nil
}
