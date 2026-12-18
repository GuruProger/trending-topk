package storage

import (
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
)

func cacheRebuildCount(t *testing.T) uint64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, metrics.CacheRebuildDuration.Write(&m))
	return m.GetHistogram().GetSampleCount()
}

func TestRingBufferStorage_BasicAddAndGetTop(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	// Добавляем события
	storage.Add(models.SearchEvent{Query: "iphone", Timestamp: time.Now().UnixMilli(), UserID: "user1"})
	storage.Add(models.SearchEvent{Query: "iphone", Timestamp: time.Now().UnixMilli(), UserID: "user2"})
	storage.Add(models.SearchEvent{Query: "samsung", Timestamp: time.Now().UnixMilli(), UserID: "user1"})

	// Проверяем топ
	top := storage.GetTop(10)
	require.Len(t, top, 2)
	assert.Equal(t, "iphone", top[0], "iphone должен быть первым (2 запроса)")
	assert.Equal(t, "samsung", top[1], "samsung должен быть вторым (1 запрос)")
}

func TestRingBufferStorage_Limit(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	// Добавляем 5 разных запросов
	for i := 0; i < 5; i++ {
		storage.Add(models.SearchEvent{
			Query:     "query" + string(rune('0'+i)),
			Timestamp: time.Now().UnixMilli(),
			UserID:    "user1",
		})
	}

	// Запрашиваем топ-3
	top := storage.GetTop(3)
	assert.Len(t, top, 3, "Должно вернуться ровно 3 элемента")
}

func TestRingBufferStorage_StopListIntegration(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	// Блокируем слово
	storage.GetStopList().Add("blocked")

	// Добавляем заблокированное и разрешенное слова
	storage.Add(models.SearchEvent{Query: "blocked", Timestamp: time.Now().UnixMilli(), UserID: "user1"})
	storage.Add(models.SearchEvent{Query: "allowed", Timestamp: time.Now().UnixMilli(), UserID: "user1"})

	// Проверяем топ
	top := storage.GetTop(10)
	require.Len(t, top, 1)
	assert.Equal(t, "allowed", top[0], "Заблокированное слово не должно попасть в топ")
}

// helper для тестов ring buffer с кастомными параметрами анти-бота.
func newStorageWithAntiBot(maxTokens int, refillInterval time.Duration) *RingBufferStorage {
	opts := DefaultOptions()
	opts.AntiBot.MaxTokens = maxTokens
	opts.AntiBot.RefillInterval = refillInterval
	return NewRingBufferStorageWithOptions(5*time.Minute, time.Second, opts)
}

func TestRingBufferStorage_AntiBotIntegration(t *testing.T) {
	storage := newStorageWithAntiBot(1, 10*time.Second)

	// Первый запрос проходит
	storage.Add(models.SearchEvent{Query: "iphone", Timestamp: time.Now().UnixMilli(), UserID: "user1"})

	// Повторные запросы от того же пользователя блокируются анти-ботом
	storage.Add(models.SearchEvent{Query: "iphone", Timestamp: time.Now().UnixMilli(), UserID: "user1"})
	storage.Add(models.SearchEvent{Query: "iphone", Timestamp: time.Now().UnixMilli(), UserID: "user1"})

	// Но от другого пользователя проходит
	storage.Add(models.SearchEvent{Query: "iphone", Timestamp: time.Now().UnixMilli(), UserID: "user2"})

	top := storage.GetTop(10)
	require.Len(t, top, 1)
	assert.Equal(t, "iphone", top[0])

	// Проверяем счетчик (должен быть 2, а не 4)
	// Для этого нужно проверить внутреннее состояние
	storage.mu.RLock()
	count := storage.aggregated["iphone"]
	storage.mu.RUnlock()

	assert.Equal(t, 2, count, "Анти-бот должен отфильтровать дубликаты")
}

func TestRingBufferStorage_EmptyResult(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	// Пустое хранилище
	top := storage.GetTop(10)
	assert.Empty(t, top, "Пустое хранилище должно возвращать пустой результат")
}

func TestRingBufferStorage_OutOfOrderEvents(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	now := time.Now().UnixMilli()

	// Добавляем событие из "будущего"
	storage.Add(models.SearchEvent{Query: "future", Timestamp: now + 10000, UserID: "user1"})

	// Добавляем событие из "прошлого" (в пределах окна)
	storage.Add(models.SearchEvent{Query: "past", Timestamp: now - 5000, UserID: "user1"})

	// Добавляем текущее событие
	storage.Add(models.SearchEvent{Query: "present", Timestamp: now, UserID: "user1"})

	top := storage.GetTop(10)
	assert.Len(t, top, 3, "Все события в пределах окна должны быть учтены")
}

func TestRingBufferStorage_OldEventsIgnored(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	// Событие старше 5 минут
	oldTimestamp := time.Now().Add(-6 * time.Minute).UnixMilli()
	storage.Add(models.SearchEvent{Query: "old", Timestamp: oldTimestamp, UserID: "user1"})

	// Текущее событие
	storage.Add(models.SearchEvent{Query: "new", Timestamp: time.Now().UnixMilli(), UserID: "user1"})

	top := storage.GetTop(10)
	require.Len(t, top, 1)
	assert.Equal(t, "new", top[0], "Старые события должны игнорироваться")
}

func TestRingBufferStorage_CacheTTL(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)
	storage.cacheTTL = 100 * time.Millisecond // Уменьшаем TTL для теста

	storage.Add(models.SearchEvent{Query: "iphone", Timestamp: time.Now().UnixMilli(), UserID: "user1"})

	// Первый вызов
	top1 := storage.GetTop(10)
	require.Len(t, top1, 1)

	// Сразу второй вызов - должен вернуться кэш
	top2 := storage.GetTop(10)
	assert.Equal(t, top1, top2, "Повторный вызов должен вернуть кэшированный результат")

	// Ждем истечения TTL
	time.Sleep(150 * time.Millisecond)

	// Добавляем новое событие
	storage.Add(models.SearchEvent{Query: "samsung", Timestamp: time.Now().UnixMilli(), UserID: "user1"})

	// Третий вызов - должен пересчитать
	top3 := storage.GetTop(10)
	assert.Len(t, top3, 2, "После истечения TTL должен пересчитать")
}

func TestRingBufferStorage_BucketRotation(t *testing.T) {
	// Маленькое окно для быстрого теста (10 секунд)
	storage := NewRingBufferStorage(10*time.Second, time.Second)

	now := time.Now().Unix()

	// Добавляем событие в текущую секунду
	storage.Add(models.SearchEvent{Query: "query1", Timestamp: now * 1000, UserID: "user1"})

	// Добавляем событие через 11 секунд (старый бакет должен очиститься)
	futureTime := (now + 11) * 1000
	storage.Add(models.SearchEvent{Query: "query2", Timestamp: futureTime, UserID: "user1"})

	top := storage.GetTop(10)
	require.Len(t, top, 1)
	assert.Equal(t, "query2", top[0], "Старое событие должно быть вытеснено")
}

func TestRingBufferStorage_CustomBucketSize(t *testing.T) {
	// Окно 10 секунд, бакет 2 секунды => 5 бакетов.
	storage := NewRingBufferStorage(10*time.Second, 2*time.Second)

	base := time.Now().Unix()
	// События в одном 2-секундном бакете агрегируются.
	storage.Add(models.SearchEvent{Query: "same-bucket", Timestamp: (base/2*2)*1000 + 100, UserID: "user-1"})
	storage.Add(models.SearchEvent{Query: "same-bucket", Timestamp: (base/2*2)*1000 + 1900, UserID: "user-2"})
	// Событие через 6 секунд (3 бакета) попадает в другой бакет.
	storage.Add(models.SearchEvent{Query: "later", Timestamp: (base/2*2 + 6) * 1000, UserID: "user-3"})

	storage.mu.RLock()
	assert.Equal(t, int64(2), storage.bucketSeconds)
	assert.Equal(t, 5, storage.bucketCount)
	count := storage.aggregated["same-bucket"]
	storage.mu.RUnlock()
	assert.Equal(t, 2, count)

	top := storage.GetTop(10)
	assert.Equal(t, []string{"same-bucket", "later"}, top)
}

func TestRingBufferStorage_SlidingWindowEviction(t *testing.T) {
	storage := NewRingBufferStorage(10*time.Second, time.Second)

	base := time.Now().Unix()
	storage.Add(models.SearchEvent{Query: "old", Timestamp: base * 1000, UserID: "user-1"})
	storage.Add(models.SearchEvent{Query: "mid", Timestamp: (base + 5) * 1000, UserID: "user-2"})
	storage.Add(models.SearchEvent{Query: "new", Timestamp: (base + 10) * 1000, UserID: "user-3"})

	top := storage.GetTop(10)
	assert.Equal(t, []string{"mid", "new"}, top, "событие старше окна должно быть вытеснено при прокрутке бакета")

	storage.mu.RLock()
	_, oldPresent := storage.aggregated["old"]
	storage.mu.RUnlock()
	assert.False(t, oldPresent)
}

func TestRingBufferStorage_SameQueryMultipleUsers(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	// Один запрос от 5 разных пользователей
	for i := 0; i < 5; i++ {
		storage.Add(models.SearchEvent{
			Query:     "popular",
			Timestamp: time.Now().UnixMilli(),
			UserID:    "user" + string(rune('0'+i)),
		})
	}

	top := storage.GetTop(10)
	require.Len(t, top, 1)

	storage.mu.RLock()
	count := storage.aggregated["popular"]
	storage.mu.RUnlock()

	assert.Equal(t, 5, count, "Один запрос от разных пользователей должен считаться 5 раз")
}

func TestRingBufferStorage_MultipleQueriesSorting(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	// Добавляем запросы с разной частотой
	for i := 0; i < 10; i++ {
		storage.Add(models.SearchEvent{Query: "popular", Timestamp: time.Now().UnixMilli(), UserID: "user" + string(rune('0'+i))})
	}
	for i := 0; i < 5; i++ {
		storage.Add(models.SearchEvent{Query: "medium", Timestamp: time.Now().UnixMilli(), UserID: "user" + string(rune('0'+i))})
	}
	for i := 0; i < 1; i++ {
		storage.Add(models.SearchEvent{Query: "rare", Timestamp: time.Now().UnixMilli(), UserID: "user1"})
	}

	top := storage.GetTop(10)
	require.Len(t, top, 3)
	assert.Equal(t, "popular", top[0], "Самый популярный должен быть первым")
	assert.Equal(t, "medium", top[1], "Средний по популярности - вторым")
	assert.Equal(t, "rare", top[2], "Редкий - третьим")
}

func TestRingBufferStorage_GetTop_ConcurrentAccess(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	// Заполняем данными
	for i := 0; i < 100; i++ {
		storage.Add(models.SearchEvent{
			Query:     "query" + string(rune('0'+i%10)),
			Timestamp: time.Now().UnixMilli(),
			UserID:    "user" + string(rune('0'+i)),
		})
	}

	var wg sync.WaitGroup

	// Запускаем 50 горутин на чтение
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = storage.GetTop(10)
		}()
	}

	// И 50 горутин на запись
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			storage.Add(models.SearchEvent{
				Query:     "query",
				Timestamp: time.Now().UnixMilli(),
				UserID:    "user",
			})
		}(i)
	}

	wg.Wait()
	// Если дошли сюда без паники и deadlock - тест пройден
}

func TestRingBufferStorage_IncrementalAggregation(t *testing.T) {
	storage := newStorageWithAntiBot(1, 10*time.Second)

	// Добавляем одно и то же событие 100 раз
	for i := 0; i < 100; i++ {
		storage.Add(models.SearchEvent{
			Query:     "test",
			Timestamp: time.Now().UnixMilli(),
			UserID:    "user" + string(rune('0'+i%10)), // 10 разных пользователей
		})
	}

	// Проверяем, что агрегатор правильно посчитал
	storage.mu.RLock()
	count := storage.aggregated["test"]
	storage.mu.RUnlock()

	// Должно быть 10 (по одному от каждого пользователя, анти-бот не дает больше)
	assert.Equal(t, 10, count, "Инкрементальная агрегация должна работать корректно")
}

func TestRingBufferStorage_FarFutureEventResetsWindowWithoutHang(t *testing.T) {
	storage := NewRingBufferStorage(10*time.Second, time.Second)

	now := time.Now()
	storage.Add(models.SearchEvent{Query: "fresh", Timestamp: now.UnixMilli(), UserID: "user-1"})

	// Одно событие на год вперед не должно вешать сервис на миллионах итераций.
	storage.Add(models.SearchEvent{
		Query:     "future",
		Timestamp: now.Add(365 * 24 * time.Hour).UnixMilli(),
		UserID:    "user-2",
	})

	top := storage.GetTop(10)
	assert.Equal(t, []string{"future"}, top, "старое окно должно быть сброшено далеким будущим событием")

	storage.mu.RLock()
	_, oldStillThere := storage.aggregated["fresh"]
	storage.mu.RUnlock()
	assert.False(t, oldStillThere)
}

func TestRingBufferStorage_WindowBoundaryDoesNotWipeCurrentSecond(t *testing.T) {
	storage := NewRingBufferStorage(10*time.Second, time.Second)

	base := time.Now().Unix()
	freshTs := base * 1000
	boundaryTs := (base - 10) * 1000 // ровно bucketCount секунд назад

	storage.Add(models.SearchEvent{Query: "fresh", Timestamp: freshTs, UserID: "user-1"})
	storage.Add(models.SearchEvent{Query: "boundary", Timestamp: boundaryTs, UserID: "user-2"})

	top := storage.GetTop(10)
	assert.Equal(t, []string{"fresh"}, top, "событие ровно на границе окна должно быть отброшено, не затирая свежую секунду")

	storage.mu.RLock()
	count := storage.aggregated["fresh"]
	_, boundaryPresent := storage.aggregated["boundary"]
	storage.mu.RUnlock()
	assert.Equal(t, 1, count, "данные текущей секунды должны сохраниться")
	assert.False(t, boundaryPresent)
}

func TestRingBufferStorage_EmptyResultIsCached(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)

	before := cacheRebuildCount(t)
	assert.Empty(t, storage.GetTop(10))
	assert.Equal(t, before+1, cacheRebuildCount(t))

	// Повторный запрос к пустому хранилищу должен обслуживаться кэшем без пересборки.
	assert.Empty(t, storage.GetTop(10))
	assert.Equal(t, before+1, cacheRebuildCount(t), "пустой результат тоже должен кэшироваться")
}

func TestRingBufferStorage_ConcurrentGetTopSingleFlight(t *testing.T) {
	storage := NewRingBufferStorage(5*time.Minute, time.Second)
	now := time.Now().UnixMilli()
	for i := 0; i < 50; i++ {
		storage.Add(models.SearchEvent{
			Query:     "query-" + string(rune('a'+i%26)),
			Timestamp: now,
			UserID:    "user-" + string(rune('a'+i)),
		})
	}

	before := cacheRebuildCount(t)
	const goroutines = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = storage.GetTop(10)
		}()
	}
	close(start)
	wg.Wait()

	assert.Equal(t, before+1, cacheRebuildCount(t), "параллельные читатели должны пересобирать кэш только один раз")
}

func eventsProcessedCount(t *testing.T, status string) float64 {
	t.Helper()
	var m dto.Metric
	counter := metrics.EventsProcessedTotal.WithLabelValues(status)
	require.NoError(t, counter.Write(&m))
	return m.GetCounter().GetValue()
}

func TestRingBufferStorage_RejectsQueryOverMaxLength(t *testing.T) {
	opts := DefaultOptions()
	opts.MaxQueryLength = 10
	store := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, opts)

	beforeTooLong := eventsProcessedCount(t, "query_too_long")
	now := time.Now().UnixMilli()

	store.Add(models.SearchEvent{Query: "01234567890", Timestamp: now, UserID: "user-1"})
	store.Add(models.SearchEvent{Query: "0123456789", Timestamp: now, UserID: "user-1"})

	assert.Equal(t, beforeTooLong+1, eventsProcessedCount(t, "query_too_long"))
	assert.Equal(t, []string{"0123456789"}, store.GetTop(10))

	total, _ := store.antiBot.Stats()
	assert.Equal(t, int64(1), total, "слишком длинный query должен отбрасываться до анти-бота и его LRU")
}

func TestRingBufferStorage_LimitsUniqueQueries(t *testing.T) {
	opts := DefaultOptions()
	opts.MaxUniqueQueries = 2
	opts.CacheTTL = time.Millisecond
	opts.AntiBot.MaxTokens = 10
	store := NewRingBufferStorageWithOptions(4*time.Second, time.Second, opts)

	base := time.Now().Unix()
	store.Add(models.SearchEvent{Query: "q1", Timestamp: base * 1000, UserID: "user-1"})
	store.Add(models.SearchEvent{Query: "q2", Timestamp: base * 1000, UserID: "user-2"})

	beforeExceeded := eventsProcessedCount(t, "cardinality_exceeded")
	store.Add(models.SearchEvent{Query: "q3", Timestamp: base * 1000, UserID: "user-3"})
	assert.Equal(t, beforeExceeded+1, eventsProcessedCount(t, "cardinality_exceeded"))
	assert.Equal(t, []string{"q1", "q2"}, store.GetTop(10))

	// Уже известный query принимается и при заполненном лимите.
	store.Add(models.SearchEvent{Query: "q1", Timestamp: base * 1000, UserID: "user-4"})
	store.mu.RLock()
	assert.Len(t, store.aggregated, 2)
	assert.Equal(t, 2, store.aggregated["q1"])
	store.mu.RUnlock()

	// После прокрутки окна старые уникальные ключи освобождают место новым.
	store.Add(models.SearchEvent{Query: "q4", Timestamp: (base + 5) * 1000, UserID: "user-5"})
	store.mu.RLock()
	assert.Equal(t, map[string]int{"q4": 1}, store.aggregated)
	store.mu.RUnlock()

	time.Sleep(2 * time.Millisecond)
	assert.Equal(t, []string{"q4"}, store.GetTop(10))
}

func TestRingBufferStorage_ExposesWindowMetrics(t *testing.T) {
	NewRingBufferStorage(10*time.Second, 2*time.Second)

	var buckets, maxUnique, window dto.Metric
	require.NoError(t, metrics.StorageBucketCount.Write(&buckets))
	require.NoError(t, metrics.StorageMaxUniqueQueries.Write(&maxUnique))
	require.NoError(t, metrics.StorageWindowSeconds.Write(&window))

	assert.Equal(t, float64(5), buckets.GetGauge().GetValue())
	assert.Equal(t, float64(DefaultOptions().MaxUniqueQueries), maxUnique.GetGauge().GetValue())
	assert.Equal(t, float64(10), window.GetGauge().GetValue())
}
