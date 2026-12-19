package storage

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
)

type Bucket struct {
	Timestamp int64
	Queries   map[string]int
}

type RingBufferStorage struct {
	mu sync.RWMutex

	buckets     []*Bucket
	bucketCount int
	// bucketSeconds — длительность одного бакета в секундах (целое число).
	// Все внутренние таймстемпы хранятся в номерах бакетов, а не в секундах.
	bucketSeconds int64

	aggregated map[string]int

	totalEvents int64 // Сумма всех count в агрегаторе, для метрики TotalEventsCount

	// Лимиты защищают память от высококардинальных и длинных запросов.
	maxQueryLength   int
	maxUniqueQueries int

	currentBucket int64

	cachedTop       []QueryCount
	cacheValidUntil time.Time
	cacheTTL        time.Duration

	// rebuildDone закрывается, когда текущая пересборка кэша завершена.
	// Пока он не nil, остальные читатели ждут вместо повторной пересборки (single-flight).
	rebuildDone chan struct{}

	// Стоп-лист для фильтрации нежелательных запросов.
	// Может быть локальным или разделяемым между шардами/репликами.
	stopList StopListStore

	// Анти-бот для защиты от накруток.
	antiBot AntiBotLimiter

	// Атомарные счётчики для дешёвой агрегации метрик между шардами.
	uniqueQueries    atomic.Int64
	totalEventsCount atomic.Int64

	// emitGauges выключен у шардов: агрегированные gauge'и обновляет ShardedStorage.
	emitGauges bool
}

func NewRingBufferStorage(windowSize, bucketSize time.Duration) *RingBufferStorage {
	return NewRingBufferStorageWithOptions(windowSize, bucketSize, DefaultOptions())
}

// NewRingBufferStorageWithOptions создает хранилище с явно заданными параметрами.
// Нулевые/отрицательные значения заменяются значениями по умолчанию;
// bucketSize не кратный секунде сбрасывается к 1s.
func NewRingBufferStorageWithOptions(windowSize, bucketSize time.Duration, opts Options) *RingBufferStorage {
	return newRingBufferStorage(windowSize, bucketSize, opts, Dependencies{}, true)
}

// newRingBufferStorage создает кольцо с заданными зависимостями.
// emitGauges=false используется шардами: глобальные gauge'и обновляет ShardedStorage.
func newRingBufferStorage(windowSize, bucketSize time.Duration, opts Options, deps Dependencies, emitGauges bool) *RingBufferStorage {
	if bucketSize < time.Second || bucketSize%time.Second != 0 {
		bucketSize = time.Second
	}
	bucketSeconds := int64(bucketSize / time.Second)

	defaults := DefaultOptions()
	if opts.CacheTTL <= 0 {
		opts.CacheTTL = defaults.CacheTTL
	}
	if opts.MaxQueryLength <= 0 {
		opts.MaxQueryLength = defaults.MaxQueryLength
	}
	if opts.MaxUniqueQueries <= 0 {
		opts.MaxUniqueQueries = defaults.MaxUniqueQueries
	}

	bucketCount := int(windowSize / bucketSize)
	if bucketCount < 1 {
		bucketCount = 1
	}
	buckets := make([]*Bucket, bucketCount)
	for i := range buckets {
		buckets[i] = &Bucket{
			Timestamp: -1,
			Queries:   make(map[string]int),
		}
	}

	stopList := deps.StopList
	if stopList == nil {
		stopList = NewStopListWithFile(opts.StopListFile)
	}
	antiBot := deps.AntiBot
	if antiBot == nil {
		antiBot = NewAntiBotWithConfig(opts.AntiBot)
	}

	if emitGauges {
		metrics.StorageBucketCount.Set(float64(bucketCount))
		metrics.StorageMaxUniqueQueries.Set(float64(opts.MaxUniqueQueries))
		metrics.StorageWindowSeconds.Set(float64(bucketCount) * float64(bucketSeconds))
	}

	return &RingBufferStorage{
		buckets:          buckets,
		bucketCount:      bucketCount,
		bucketSeconds:    bucketSeconds,
		aggregated:       make(map[string]int),
		cacheTTL:         opts.CacheTTL,
		maxQueryLength:   opts.MaxQueryLength,
		maxUniqueQueries: opts.MaxUniqueQueries,

		stopList:   stopList,
		antiBot:    antiBot,
		emitGauges: emitGauges,
	}
}

func (s *RingBufferStorage) Add(event models.SearchEvent) {
	// Длинные query отбрасываем до попадания в карты и кэши:
	// это защищает память от раздутых строк.
	if s.maxQueryLength > 0 && len(event.Query) > s.maxQueryLength {
		metrics.EventsProcessedTotal.WithLabelValues("query_too_long").Inc()
		return
	}

	// Проверяем стоп-лист перед добавлением
	if s.stopList.IsBlocked(event.Query) {
		metrics.EventsProcessedTotal.WithLabelValues("blocked_stoplist").Inc()
		return
	}

	// Проверяем анти-бот: если это накрутка, игнорируем запрос
	if !s.antiBot.Allow(event.UserID, event.Query) {
		metrics.EventsProcessedTotal.WithLabelValues("blocked_antibot").Inc()
		return
	}

	eventBucket := event.Timestamp / 1000 / s.bucketSeconds

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.currentBucket == 0 {
		s.currentBucket = eventBucket
	}

	// Событие на границе окна или старше - игнорируем.
	// Строгое <= важно: событие ровно на bucketCount бакетов старше попало бы
	// в тот же индекс кольца, что и текущий бакет, и затёрло бы свежие данные.
	if eventBucket <= s.currentBucket-int64(s.bucketCount) {
		metrics.EventsProcessedTotal.WithLabelValues("outdated").Inc()
		return
	}

	if eventBucket > s.currentBucket {
		// Событие из далекого будущего (или долгий простой consumer'а):
		// всё, что есть в окне, относительно него уже устарело, поэтому
		// сбрасываем окно целиком, не проходя циклом миллионы бакетов под мьютексом.
		if eventBucket-s.currentBucket >= int64(s.bucketCount) {
			s.resetWindow(eventBucket)
		} else {
			for b := s.currentBucket + 1; b <= eventBucket; b++ {
				s.moveToNewBucket(b)
			}
			s.currentBucket = eventBucket
		}
	}

	// Новые уникальные query сверх лимита не принимаем, уже известные — принимаем.
	if _, exists := s.aggregated[event.Query]; !exists && len(s.aggregated) >= s.maxUniqueQueries {
		metrics.EventsProcessedTotal.WithLabelValues("cardinality_exceeded").Inc()
		return
	}

	s.incrementBucket(eventBucket, event.Query)
	metrics.EventsProcessedTotal.WithLabelValues("accepted").Inc()
}

// GetStopList возвращает стоп-лист для управления из API.
func (s *RingBufferStorage) GetStopList() StopListStore {
	return s.stopList
}

// Ready проверяет доступность внешних зависимостей (Redis) для /ready.
func (s *RingBufferStorage) Ready(ctx context.Context) error {
	if p, ok := s.stopList.(interface{ Ping(context.Context) error }); ok {
		return p.Ping(ctx)
	}
	return nil
}

// stats возвращает текущие атомарные счётчики шарда для агрегации метрик.
func (s *RingBufferStorage) stats() (unique, total int64) {
	return s.uniqueQueries.Load(), s.totalEventsCount.Load()
}

// incrementBucket добавляет событие в бакет и обновляет глобальный агрегатор.
// Вместе с этим обновляем gauge-метрики, чтобы они отражали актуальное состояние памяти.
func (s *RingBufferStorage) incrementBucket(bucketNum int64, query string) {
	idx := int(bucketNum % int64(s.bucketCount))
	bucket := s.buckets[idx]

	if bucket.Timestamp != bucketNum && bucket.Timestamp != -1 {
		s.clearBucket(bucket)
		bucket.Timestamp = bucketNum
		bucket.Queries = make(map[string]int)
	}

	if bucket.Timestamp == -1 {
		bucket.Timestamp = bucketNum
	}

	bucket.Queries[query]++
	s.aggregated[query]++
	s.totalEvents++

	s.syncCountersLocked()
}

// syncCountersLocked обновляет атомарные счётчики (для шардов) и, если включено,
// глобальные gauge'и. Вызывается под write-lock.
func (s *RingBufferStorage) syncCountersLocked() {
	s.uniqueQueries.Store(int64(len(s.aggregated)))
	s.totalEventsCount.Store(s.totalEvents)
	if s.emitGauges {
		metrics.UniqueQueriesCount.Set(float64(len(s.aggregated)))
		metrics.TotalEventsCount.Set(float64(s.totalEvents))
	}
}

func (s *RingBufferStorage) moveToNewBucket(newBucket int64) {
	idx := int(newBucket % int64(s.bucketCount))
	bucket := s.buckets[idx]
	s.clearBucket(bucket)

	bucket.Timestamp = newBucket
	bucket.Queries = make(map[string]int)
}

// resetWindow полностью очищает окно и переводит его на бакет newBucket.
// Используется при скачке timestamp больше размера окна.
func (s *RingBufferStorage) resetWindow(newBucket int64) {
	for _, bucket := range s.buckets {
		bucket.Timestamp = -1
		bucket.Queries = make(map[string]int)
	}
	s.aggregated = make(map[string]int)
	s.totalEvents = 0
	s.currentBucket = newBucket
	s.syncCountersLocked()
}

// clearBucket вычитает старые значения из глобального счетчика перед повторным использованием интервала
func (s *RingBufferStorage) clearBucket(bucket *Bucket) {
	if bucket.Timestamp == -1 {
		return
	}

	for query, count := range bucket.Queries {
		newVal := s.aggregated[query] - count
		if newVal <= 0 {
			delete(s.aggregated, query)
		} else {
			s.aggregated[query] = newVal
		}
		s.totalEvents -= int64(count)
	}

	bucket.Timestamp = -1
	// Обновляем счётчики после очистки - показываем реальное состояние памяти.
	s.syncCountersLocked()
}

func (s *RingBufferStorage) GetTop(limit int) []string {
	entries := s.GetTopEntries(limit)
	result := make([]string, len(entries))
	for i := range entries {
		result[i] = entries[i].Query
	}
	return result
}

// GetTopEntries возвращает top-K вместе со счётчиками.
// Кэш и single-flight пересборка общие с GetTop.
func (s *RingBufferStorage) GetTopEntries(limit int) []QueryCount {
	for {
		// Быстрый путь: кэш валиден (в том числе если он пустой).
		s.mu.RLock()
		if time.Now().Before(s.cacheValidUntil) {
			result := s.copyTopLocked(limit)
			s.mu.RUnlock()
			return result
		}
		s.mu.RUnlock()

		s.mu.Lock()
		// Повторная проверка под write-lock: возможно, кэш уже пересобрали.
		if time.Now().Before(s.cacheValidUntil) {
			result := s.copyTopLocked(limit)
			s.mu.Unlock()
			return result
		}
		// Кто-то уже пересобирает кэш - ждем его и пробуем снова.
		if s.rebuildDone != nil {
			done := s.rebuildDone
			s.mu.Unlock()
			<-done
			continue
		}
		done := make(chan struct{})
		s.rebuildDone = done
		s.mu.Unlock()

		return s.rebuildCache(limit, done)
	}
}

func (s *RingBufferStorage) copyTopLocked(limit int) []QueryCount {
	n := limit
	if n < 0 {
		n = 0
	}
	if n > len(s.cachedTop) {
		n = len(s.cachedTop)
	}
	result := make([]QueryCount, n)
	copy(result, s.cachedTop[:n])
	return result
}

// rebuildCache - самая тяжелая операция в системе.
// Измеряем её длительность через гистограмму, чтобы вовремя заметить деградацию.
// Вызывается только лидером (GetTop выставил s.rebuildDone); по завершении
// закрывает done, отпуская ожидающих читателей.
func (s *RingBufferStorage) rebuildCache(limit int, done chan struct{}) (result []QueryCount) {
	start := time.Now()
	defer func() {
		metrics.CacheRebuildDuration.Observe(time.Since(start).Seconds())
	}()
	defer func() {
		s.mu.Lock()
		s.rebuildDone = nil
		s.mu.Unlock()
		close(done)
	}()

	s.mu.Lock()

	// Очищаем устаревшие бакеты перед агрегацией
	currentBucket := time.Now().Unix() / s.bucketSeconds
	cutoffBucket := currentBucket - int64(s.bucketCount)

	// Продвигаем currentBucket вперед, если прошло много времени без событий.
	// Начинаем с cutoffBucket+1, а не с currentBucket+1: все бакеты старше окна
	// будут очищены при переиспользовании индексов (за cutoffBucket..currentBucket
	// проходит ровно bucketCount итераций, по одной на каждый индекс).
	// Иначе холодный старт (currentBucket == 0) сканировал бы ~1.7 млрд секунд
	// с эпохи Unix, удерживая write-lock около секунды.
	if currentBucket > s.currentBucket {
		firstBucket := s.currentBucket + 1
		if firstBucket <= cutoffBucket {
			firstBucket = cutoffBucket + 1
		}
		for b := firstBucket; b <= currentBucket; b++ {
			s.moveToNewBucket(b)
		}
		s.currentBucket = currentBucket
	}

	snapshot := make(map[string]int, len(s.aggregated))
	for q, c := range s.aggregated {
		snapshot[q] = c
	}
	s.mu.Unlock()

	entries := make([]QueryCount, 0, len(snapshot))
	for q, c := range snapshot {
		entries = append(entries, QueryCount{Query: q, Count: c})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Count != entries[j].Count {
			return entries[i].Count > entries[j].Count
		}
		return entries[i].Query < entries[j].Query
	})

	s.mu.Lock()
	s.cachedTop = entries
	s.cacheValidUntil = time.Now().Add(s.cacheTTL)
	s.mu.Unlock()

	n := limit
	if n < 0 {
		n = 0
	}
	if n > len(entries) {
		n = len(entries)
	}
	result = make([]QueryCount, n)
	copy(result, entries[:n])
	return result
}
