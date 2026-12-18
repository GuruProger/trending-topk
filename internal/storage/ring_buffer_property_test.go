package storage

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/models"
)

// invalidateCache сбрасывает TTL кэша top-K, чтобы свойство проверяло актуальное
// состояние агрегатора, а не закэшированный снимок.
func invalidateCache(s *RingBufferStorage) {
	s.mu.Lock()
	s.cacheValidUntil = time.Time{}
	s.mu.Unlock()
}

func freshTopEntries(s *RingBufferStorage, limit int) []QueryCount {
	invalidateCache(s)
	return s.GetTopEntries(limit)
}

// checkRingBufferInvariants проверяет инварианты скользящего окна:
//   - сумма счётчиков по всем бакетам равна агрегатору и totalEvents;
//   - нет отрицательных/нулевых значений;
//   - активные бакеты уникальны и лежат в (currentBucket-bucketCount, currentBucket];
//   - пустой бакет (Timestamp == -1) не содержит данных;
//   - атомарные счётчики совпадают с состоянием под мьютексом.
func checkRingBufferInvariants(t *testing.T, s *RingBufferStorage) {
	t.Helper()

	s.mu.RLock()
	defer s.mu.RUnlock()

	sums := make(map[string]int)
	var total int64
	seen := make(map[int64]struct{}, len(s.buckets))
	for _, bucket := range s.buckets {
		if bucket.Timestamp == -1 {
			if len(bucket.Queries) != 0 {
				t.Fatalf("пустой бакет содержит %d queries", len(bucket.Queries))
			}
			continue
		}
		if _, dup := seen[bucket.Timestamp]; dup {
			t.Fatalf("дублирующийся активный бакет %d", bucket.Timestamp)
		}
		seen[bucket.Timestamp] = struct{}{}
		if bucket.Timestamp <= s.currentBucket-int64(s.bucketCount) || bucket.Timestamp > s.currentBucket {
			t.Fatalf("бакет %d вне окна (current=%d, buckets=%d)", bucket.Timestamp, s.currentBucket, s.bucketCount)
		}
		for query, count := range bucket.Queries {
			if count <= 0 {
				t.Fatalf("неположительный счётчик %q=%d в бакете %d", query, count, bucket.Timestamp)
			}
			sums[query] += count
			total += int64(count)
		}
	}

	if total != s.totalEvents {
		t.Fatalf("сумма бакетов %d != totalEvents %d", total, s.totalEvents)
	}
	if got := s.totalEventsCount.Load(); got != s.totalEvents {
		t.Fatalf("атомарный totalEvents %d != %d", got, s.totalEvents)
	}
	if got := s.uniqueQueries.Load(); got != int64(len(s.aggregated)) {
		t.Fatalf("атомарный uniqueQueries %d != %d", got, len(s.aggregated))
	}
	if len(sums) != len(s.aggregated) {
		t.Fatalf("число query в бакетах %d != в агрегаторе %d", len(sums), len(s.aggregated))
	}
	for query, count := range s.aggregated {
		if count <= 0 {
			t.Fatalf("неположительное значение агрегатора %q=%d", query, count)
		}
		if sums[query] != count {
			t.Fatalf("query %q: сумма бакетов %d != агрегатор %d", query, sums[query], count)
		}
	}
}

// assertTopEntriesMatchAggregated сверяет top-K с полным отсортированным агрегатором.
func assertTopEntriesMatchAggregated(t *testing.T, s *RingBufferStorage, entries []QueryCount, limit int) {
	t.Helper()

	s.mu.RLock()
	expected := make([]QueryCount, 0, len(s.aggregated))
	for query, count := range s.aggregated {
		expected = append(expected, QueryCount{Query: query, Count: count})
	}
	s.mu.RUnlock()

	sort.Slice(expected, func(i, j int) bool {
		if expected[i].Count != expected[j].Count {
			return expected[i].Count > expected[j].Count
		}
		return expected[i].Query < expected[j].Query
	})
	if limit <= 0 {
		expected = []QueryCount{}
	} else if len(expected) > limit {
		expected = expected[:limit]
	}
	require.Equal(t, expected, entries)
}

func TestRingBuffer_InvariantsUnderRandomEvents(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	queries := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}

	for trial := 0; trial < 15; trial++ {
		store := NewRingBufferStorageWithOptions(30*time.Second, time.Second, DefaultOptions())
		nowSec := time.Now().Unix()

		for i := 0; i < 400; i++ {
			offset := int64(rng.Intn(300)) - 150
			event := models.SearchEvent{
				Query:     queries[rng.Intn(len(queries))],
				Timestamp: (nowSec+offset)*1000 + int64(rng.Intn(1000)),
				UserID:    "",
			}
			store.Add(event)
			checkRingBufferInvariants(t, store)

			if i%29 == 0 {
				limit := rng.Intn(8)
				entries := freshTopEntries(store, limit)
				assertTopEntriesMatchAggregated(t, store, entries, limit)
				checkRingBufferInvariants(t, store)
			}
		}
	}
}

func TestRingBuffer_OldEventsDoNotAffectTop(t *testing.T) {
	store := NewRingBufferStorageWithOptions(10*time.Second, time.Second, DefaultOptions())
	now := time.Now()
	nowMs := now.UnixMilli()
	nowSec := now.Unix()

	for i := 0; i < 5; i++ {
		store.Add(models.SearchEvent{Query: "fresh", Timestamp: nowMs, UserID: ""})
	}
	for i := 0; i < 2; i++ {
		store.Add(models.SearchEvent{Query: "second", Timestamp: nowMs, UserID: ""})
	}
	before := freshTopEntries(store, 10)
	require.Equal(t, []QueryCount{
		{Query: "fresh", Count: 5},
		{Query: "second", Count: 2},
	}, before)

	// Ровно на границе окна (currentBucket - bucketCount) и глубже старые события
	// должны отбрасываться и не влиять ни на топ, ни на агрегатор.
	store.Add(models.SearchEvent{Query: "boundary", Timestamp: (nowSec - 10) * 1000, UserID: ""})
	store.Add(models.SearchEvent{Query: "ancient", Timestamp: (nowSec - 3600) * 1000, UserID: ""})

	after := freshTopEntries(store, 10)
	require.Equal(t, before, after)

	store.mu.RLock()
	_, hasBoundary := store.aggregated["boundary"]
	_, hasAncient := store.aggregated["ancient"]
	freshCount := store.aggregated["fresh"]
	store.mu.RUnlock()
	require.False(t, hasBoundary)
	require.False(t, hasAncient)
	require.Equal(t, 5, freshCount)
	checkRingBufferInvariants(t, store)
}

func TestRingBuffer_WindowBoundaryKeepsFreshData(t *testing.T) {
	store := NewRingBufferStorageWithOptions(5*time.Second, time.Second, DefaultOptions())
	nowSec := time.Now().Unix()

	// oldest попадает в тот же индекс кольца, что и следующий бакет после текущего.
	oldestBucket := nowSec - 4
	for i := 0; i < 3; i++ {
		store.Add(models.SearchEvent{Query: "oldest", Timestamp: oldestBucket * 1000, UserID: ""})
	}
	for i := 0; i < 2; i++ {
		store.Add(models.SearchEvent{Query: "fresh", Timestamp: nowSec * 1000, UserID: ""})
	}
	checkRingBufferInvariants(t, store)

	// Сдвиг окна на один бакет переиспользует слот oldest, но не должен затирать fresh.
	store.Add(models.SearchEvent{Query: "new", Timestamp: (nowSec + 1) * 1000, UserID: ""})
	checkRingBufferInvariants(t, store)

	store.mu.RLock()
	_, hasOldest := store.aggregated["oldest"]
	freshCount := store.aggregated["fresh"]
	newCount := store.aggregated["new"]
	store.mu.RUnlock()
	require.False(t, hasOldest)
	require.Equal(t, 2, freshCount, "свежие данные не должны затираться на границе окна")
	require.Equal(t, 1, newCount)
}

func FuzzRingBufferInvariants(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0, 1, 2, 1, 0, 0, 0, 2, 3})
	f.Add([]byte{255, 255, 255, 255, 0, 0, 0, 0, 0, 0, 7, 9})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 2048 {
			data = data[:2048]
		}

		store := NewRingBufferStorageWithOptions(30*time.Second, time.Second, DefaultOptions())
		nowSec := time.Now().Unix()

		for i := 0; i+6 <= len(data); i += 6 {
			offset := int64(binary.LittleEndian.Uint32(data[i:i+4])%240) - 120
			query := fmt.Sprintf("q%d", int(data[i+4])%8)
			timestamp := (nowSec+offset)*1000 + int64(data[i+5])*3
			store.Add(models.SearchEvent{Query: query, Timestamp: timestamp, UserID: ""})
		}

		checkRingBufferInvariants(t, store)
		entries := freshTopEntries(store, 10)
		assertTopEntriesMatchAggregated(t, store, entries, 10)
		checkRingBufferInvariants(t, store)
	})
}
