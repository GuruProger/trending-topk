package storage

import (
	"sort"
	"sync"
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

	aggregated map[string]int

	totalEvents int64 // Сумма всех count в агрегаторе, для метрики TotalEventsCount

	currentSecond int64

	cachedTop       []cachedEntry
	cacheValidUntil time.Time
	cacheTTL        time.Duration

	// rebuildDone закрывается, когда текущая пересборка кэша завершена.
	// Пока он не nil, остальные читатели ждут вместо повторной пересборки (single-flight).
	rebuildDone chan struct{}

	// Стоп-лист для фильтрации нежелательных запросов
	stopList *StopList

	// Анти-бот для защиты от накруток
	antiBot *AntiBot
}

type cachedEntry struct {
	Query string
	Count int
}

func NewRingBufferStorage(windowSize, bucketSize time.Duration) *RingBufferStorage {
	return NewRingBufferStorageWithOptions(windowSize, bucketSize, DefaultOptions())
}

// NewRingBufferStorageWithOptions создает хранилище с явно заданными параметрами.
// Нулевые/отрицательные значения заменяются значениями по умолчанию.
func NewRingBufferStorageWithOptions(windowSize, bucketSize time.Duration, opts Options) *RingBufferStorage {
	if bucketSize != time.Second {
		bucketSize = time.Second
	}

	defaults := DefaultOptions()
	if opts.CacheTTL <= 0 {
		opts.CacheTTL = defaults.CacheTTL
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

	return &RingBufferStorage{
		buckets:     buckets,
		bucketCount: bucketCount,
		aggregated:  make(map[string]int),
		cacheTTL:    opts.CacheTTL,

		stopList: NewStopList(),
		antiBot:  NewAntiBotWithConfig(opts.AntiBot),
	}
}

func (s *RingBufferStorage) Add(event models.SearchEvent) {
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

	eventSecond := event.Timestamp / 1000

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.currentSecond == 0 {
		s.currentSecond = eventSecond
	}

	// Событие на границе окна или старше - игнорируем.
	// Строгое <= важно: событие ровно на bucketCount секунд старше попало бы
	// в тот же индекс кольца, что и текущая секунда, и затёрло бы свежие данные.
	if eventSecond <= s.currentSecond-int64(s.bucketCount) {
		metrics.EventsProcessedTotal.WithLabelValues("outdated").Inc()
		return
	}

	if eventSecond > s.currentSecond {
		// Событие из далекого будущего (или долгий простой consumer'а):
		// всё, что есть в окне, относительно него уже устарело, поэтому
		// сбрасываем окно целиком, не проходя циклом миллионы секунд под мьютексом.
		if eventSecond-s.currentSecond >= int64(s.bucketCount) {
			s.resetWindow(eventSecond)
		} else {
			for sec := s.currentSecond + 1; sec <= eventSecond; sec++ {
				s.moveToNewBucket(sec)
			}
			s.currentSecond = eventSecond
		}
	}

	s.incrementBucket(eventSecond, event.Query)
	metrics.EventsProcessedTotal.WithLabelValues("accepted").Inc()
}

// GetStopList возвращает ссылку на стоп-лист для управления из API
func (s *RingBufferStorage) GetStopList() *StopList {
	return s.stopList
}

// incrementBucket добавляет событие в бакет и обновляет глобальный агрегатор.
// Вместе с этим обновляем gauge-метрики, чтобы они отражали актуальное состояние памяти.
func (s *RingBufferStorage) incrementBucket(second int64, query string) {
	idx := int(second % int64(s.bucketCount))
	bucket := s.buckets[idx]

	if bucket.Timestamp != second && bucket.Timestamp != -1 {
		s.clearBucket(bucket)
		bucket.Timestamp = second
		bucket.Queries = make(map[string]int)
	}

	if bucket.Timestamp == -1 {
		bucket.Timestamp = second
	}

	isNewQuery := s.aggregated[query] == 0

	bucket.Queries[query]++
	s.aggregated[query]++
	s.totalEvents++

	// Обновляем метрики только при появлении нового query в системе
	if isNewQuery {
		metrics.UniqueQueriesCount.Set(float64(len(s.aggregated)))
	}
	metrics.TotalEventsCount.Set(float64(s.totalEvents))
}

func (s *RingBufferStorage) moveToNewBucket(newSecond int64) {
	idx := int(newSecond % int64(s.bucketCount))
	bucket := s.buckets[idx]
	s.clearBucket(bucket)

	bucket.Timestamp = newSecond
	bucket.Queries = make(map[string]int)
}

// resetWindow полностью очищает окно и переводит его на секунду newSecond.
// Используется при скачке timestamp больше размера окна.
func (s *RingBufferStorage) resetWindow(newSecond int64) {
	for _, bucket := range s.buckets {
		bucket.Timestamp = -1
		bucket.Queries = make(map[string]int)
	}
	s.aggregated = make(map[string]int)
	s.totalEvents = 0
	s.currentSecond = newSecond
	metrics.UniqueQueriesCount.Set(0)
	metrics.TotalEventsCount.Set(0)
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

	// Обновляем метрики после очистки - показываем реальное состояние памяти
	metrics.UniqueQueriesCount.Set(float64(len(s.aggregated)))
	metrics.TotalEventsCount.Set(float64(s.totalEvents))

	bucket.Timestamp = -1
}

func (s *RingBufferStorage) GetTop(limit int) []string {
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

func (s *RingBufferStorage) copyTopLocked(limit int) []string {
	n := limit
	if n < 0 {
		n = 0
	}
	if n > len(s.cachedTop) {
		n = len(s.cachedTop)
	}
	result := make([]string, n)
	for i := 0; i < n; i++ {
		result[i] = s.cachedTop[i].Query
	}
	return result
}

// rebuildCache - самая тяжелая операция в системе.
// Измеряем её длительность через гистограмму, чтобы вовремя заметить деградацию.
// Вызывается только лидером (GetTop выставил s.rebuildDone); по завершении
// закрывает done, отпуская ожидающих читателей.
func (s *RingBufferStorage) rebuildCache(limit int, done chan struct{}) (result []string) {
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
	currentTime := time.Now().Unix()
	cutoffTime := currentTime - int64(s.bucketCount)

	// Продвигаем currentSecond вперед, если прошло много времени без событий.
	// Начинаем с cutoffTime+1, а не с currentSecond+1: все бакеты старше окна
	// будут очищены при переиспользовании индексов (за cutoffTime..currentTime
	// проходит ровно bucketCount итераций, по одной на каждый индекс).
	// Иначе холодный старт (currentSecond == 0) сканировал бы ~1.7 млрд секунд
	// с эпохи Unix, удерживая write-lock около секунды.
	if currentTime > s.currentSecond {
		firstSecond := s.currentSecond + 1
		if firstSecond <= cutoffTime {
			firstSecond = cutoffTime + 1
		}
		for sec := firstSecond; sec <= currentTime; sec++ {
			s.moveToNewBucket(sec)
		}
		s.currentSecond = currentTime
	}

	snapshot := make(map[string]int, len(s.aggregated))
	for q, c := range s.aggregated {
		snapshot[q] = c
	}
	s.mu.Unlock()

	entries := make([]cachedEntry, 0, len(snapshot))
	for q, c := range snapshot {
		entries = append(entries, cachedEntry{Query: q, Count: c})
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
	result = make([]string, n)
	for i := 0; i < n; i++ {
		result[i] = entries[i].Query
	}
	return result
}
