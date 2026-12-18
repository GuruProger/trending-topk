package storage

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
)

func gaugeValue(t *testing.T, g prometheus.Gauge) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, g.Write(&m))
	return m.GetGauge().GetValue()
}

func TestShardIndex_DeterministicAndInRange(t *testing.T) {
	for _, query := range []string{"", "iphone", "iphone 17", "samsung galaxy", "очень длинный запрос"} {
		first := shardIndex(query, 8)
		assert.GreaterOrEqual(t, first, 0)
		assert.Less(t, first, 8)
		for i := 0; i < 10; i++ {
			assert.Equal(t, first, shardIndex(query, 8), "маршрутизация одного query должна быть стабильной")
		}
	}
}

func TestNewStorage_SelectsShardedOrSingle(t *testing.T) {
	opts := DefaultOptions()
	assert.IsType(t, &RingBufferStorage{}, NewStorage(5*time.Minute, time.Second, opts))

	opts.Shards = 3
	store := NewStorage(5*time.Minute, time.Second, opts)
	sharded, ok := store.(*ShardedStorage)
	require.True(t, ok)
	assert.Len(t, sharded.shards, 3)

	// Некорректно маленькое значение трактуется как один шард.
	assert.Len(t, NewShardedStorage(0, 5*time.Minute, time.Second, opts).shards, 1)
}

func TestShardedStorage_RoutesQueryToStableShard(t *testing.T) {
	store := NewShardedStorage(4, 5*time.Minute, time.Second, DefaultOptions())
	now := time.Now().UnixMilli()

	for i := 0; i < 100; i++ {
		query := fmt.Sprintf("query-%d", i)
		expectedShard := shardIndex(query, 4)
		store.Add(models.SearchEvent{Query: query, Timestamp: now, UserID: ""})

		for shardIdx, shard := range store.shards {
			shard.mu.RLock()
			count := shard.aggregated[query]
			shard.mu.RUnlock()
			if shardIdx == expectedShard {
				assert.Equal(t, 1, count, "query %q должен попасть в шард %d", query, expectedShard)
			} else {
				assert.Zero(t, count, "query %q не должен попадать в шард %d", query, shardIdx)
			}
		}
	}
}

func TestShardedStorage_MergesTopKAndSumsCounts(t *testing.T) {
	store := NewShardedStorage(2, 5*time.Minute, time.Second, DefaultOptions())
	now := time.Now().UnixMilli()

	// Наполняем шарды напрямую, чтобы проверить merge одинаковых query из разных шардов.
	// В штатной маршрутизации один query живёт только в одном шарде.
	for i := 0; i < 3; i++ {
		store.shards[0].Add(models.SearchEvent{Query: "hot", Timestamp: now, UserID: ""})
	}
	for i := 0; i < 2; i++ {
		store.shards[1].Add(models.SearchEvent{Query: "hot", Timestamp: now, UserID: ""})
	}
	for i := 0; i < 2; i++ {
		store.shards[0].Add(models.SearchEvent{Query: "beta", Timestamp: now, UserID: ""})
	}
	for i := 0; i < 2; i++ {
		store.shards[1].Add(models.SearchEvent{Query: "alpha", Timestamp: now, UserID: ""})
	}
	store.shards[1].Add(models.SearchEvent{Query: "rare", Timestamp: now, UserID: ""})

	entries := store.GetTopEntries(10)
	require.Equal(t, []QueryCount{
		{Query: "hot", Count: 5},
		{Query: "alpha", Count: 2},
		{Query: "beta", Count: 2},
		{Query: "rare", Count: 1},
	}, entries)
	assert.Equal(t, []string{"hot", "alpha", "beta", "rare"}, store.GetTop(10))

	limited := store.GetTopEntries(2)
	require.Equal(t, []QueryCount{{Query: "hot", Count: 5}, {Query: "alpha", Count: 2}}, limited)
	assert.Equal(t, []string{"hot", "alpha"}, store.GetTop(2))
	assert.Empty(t, store.GetTop(0))
	assert.Empty(t, store.GetTop(-5))
	assert.NotNil(t, store.GetTopEntries(-1))
}

func TestShardedStorage_SharedStopListAcrossShards(t *testing.T) {
	opts := DefaultOptions()
	opts.CacheTTL = time.Nanosecond
	store := NewShardedStorage(4, 5*time.Minute, time.Second, opts)
	now := time.Now().UnixMilli()

	require.NoError(t, store.GetStopList().Add("casino"))
	for i := 0; i < 20; i++ {
		store.Add(models.SearchEvent{Query: "casino", Timestamp: now, UserID: ""})
		store.Add(models.SearchEvent{Query: fmt.Sprintf("ok-%d", i), Timestamp: now, UserID: ""})
	}
	top := store.GetTop(100)
	assert.NotContains(t, top, "casino", "заблокированный query не должен попадать ни в один шард")
	assert.Len(t, top, 20)

	require.NoError(t, store.GetStopList().Remove("casino"))
	store.Add(models.SearchEvent{Query: "casino", Timestamp: now, UserID: ""})
	assert.Contains(t, store.GetTop(100), "casino")
}

func TestShardedStorage_AntiBotFilterAndLimit(t *testing.T) {
	opts := DefaultOptions()
	opts.AntiBot.MaxTokens = 2
	store := NewShardedStorage(4, 5*time.Minute, time.Second, opts)
	now := time.Now().UnixMilli()
	event := models.SearchEvent{Query: "iphone 17", Timestamp: now, UserID: "bot-user"}

	for i := 0; i < 2; i++ {
		store.Add(event)
	}
	store.Add(event) // третий запрос блокируется анти-ботом

	entries := store.GetTopEntries(10)
	require.Equal(t, []QueryCount{{Query: "iphone 17", Count: 2}}, entries)

	var totalShardEvents int64
	for _, shard := range store.shards {
		unique, total := shard.stats()
		assert.LessOrEqual(t, unique, int64(1))
		totalShardEvents += total
	}
	assert.Equal(t, int64(2), totalShardEvents)
}

func TestShardedStorage_AggregatesGauges(t *testing.T) {
	store := NewShardedStorage(4, 30*time.Second, time.Second, DefaultOptions())
	now := time.Now().UnixMilli()

	for i := 0; i < 12; i++ {
		store.Add(models.SearchEvent{Query: fmt.Sprintf("q-%d", i%6), Timestamp: now, UserID: ""})
	}

	assert.Equal(t, 6.0, gaugeValue(t, metrics.UniqueQueriesCount))
	assert.Equal(t, 12.0, gaugeValue(t, metrics.TotalEventsCount))
	assert.Equal(t, 30.0, gaugeValue(t, metrics.StorageBucketCount))
	assert.Equal(t, 30.0, gaugeValue(t, metrics.StorageWindowSeconds))
	assert.Equal(t, 4.0*100000.0, gaugeValue(t, metrics.StorageMaxUniqueQueries))
}

func TestShardedStorage_MatchesSingleStorage(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	opts := DefaultOptions()
	opts.CacheTTL = time.Nanosecond

	single := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, opts)
	sharded := NewShardedStorage(4, 5*time.Minute, time.Second, opts)

	now := time.Now().UnixMilli()
	for i := 0; i < 500; i++ {
		query := fmt.Sprintf("query-%d", rng.Intn(30))
		event := models.SearchEvent{
			Query:     query,
			Timestamp: now - int64(rng.Intn(60_000)),
			UserID:    "",
		}
		single.Add(event)
		sharded.Add(event)
	}

	for _, limit := range []int{0, 1, 5, 10, 100} {
		assert.Equal(t, single.GetTopEntries(limit), sharded.GetTopEntries(limit), "limit=%d", limit)
		assert.Equal(t, single.GetTop(limit), sharded.GetTop(limit), "limit=%d", limit)
	}
}

func TestShardedStorage_ConcurrentAddAndRead(t *testing.T) {
	opts := DefaultOptions()
	opts.CacheTTL = time.Nanosecond
	store := NewShardedStorage(4, 5*time.Minute, time.Second, opts)
	now := time.Now().UnixMilli()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				store.Add(models.SearchEvent{
					Query:     fmt.Sprintf("q-%d", (g*31+i)%40),
					Timestamp: now,
					UserID:    "",
				})
			}
		}(g)
	}
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				top := store.GetTop(5)
				assert.LessOrEqual(t, len(top), 5)
				entries := store.GetTopEntries(5)
				for j := 1; j < len(entries); j++ {
					prev, cur := entries[j-1], entries[j]
					if prev.Count < cur.Count {
						t.Errorf("нарушен порядок по count: %+v", entries)
					}
					if prev.Count == cur.Count && prev.Query > cur.Query {
						t.Errorf("нарушен порядок по query: %+v", entries)
					}
				}
			}
		}()
	}
	wg.Wait()

	entries := store.GetTopEntries(100)
	require.NotEmpty(t, entries)
	var total int64
	for _, entry := range entries {
		assert.Positive(t, entry.Count)
		total += int64(entry.Count)
	}
	assert.Equal(t, int64(800), total)
	// Проверка сортировки итогового merged-результата.
	assert.True(t, sort.SliceIsSorted(entries, func(i, j int) bool {
		if entries[i].Count != entries[j].Count {
			return entries[i].Count > entries[j].Count
		}
		return entries[i].Query < entries[j].Query
	}))
}

func TestShardedStorage_GaugesRefreshAfterExpiryOnRead(t *testing.T) {
	opts := DefaultOptions()
	opts.CacheTTL = time.Nanosecond
	store := NewShardedStorage(4, 2*time.Second, time.Second, opts)
	nowSec := time.Now().Unix()

	// bucket на границе окна: после сдвига окна при чтении он будет вытеснен.
	store.Add(models.SearchEvent{Query: "old", Timestamp: (nowSec - 2) * 1000, UserID: ""})
	assert.Equal(t, 1.0, gaugeValue(t, metrics.TotalEventsCount))
	assert.Equal(t, 1.0, gaugeValue(t, metrics.UniqueQueriesCount))

	// Чтение пересобирает кэш, очищает устаревший бакет и обновляет атомарные
	// счётчики шарда; агрегированные gauge'и должны обновиться без нового Add.
	assert.Empty(t, store.GetTopEntries(10))
	assert.Equal(t, 0.0, gaugeValue(t, metrics.TotalEventsCount))
	assert.Equal(t, 0.0, gaugeValue(t, metrics.UniqueQueriesCount))
}
