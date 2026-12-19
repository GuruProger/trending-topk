package storage

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/models"
)

func discardTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func snapshotTestOptions(maxUnique int) Options {
	opts := DefaultOptions()
	opts.MaxUniqueQueries = maxUnique
	opts.CacheTTL = time.Millisecond
	opts.AntiBot.MaxTokens = 10000
	opts.AntiBot.RefillInterval = time.Millisecond
	opts.AntiBot.TTL = time.Hour
	return opts
}

func addTestEvent(store TrendingStorage, query string, ts time.Time, count int) {
	for i := 0; i < count; i++ {
		store.Add(models.SearchEvent{
			Query:     query,
			Timestamp: ts.UnixMilli(),
			UserID:    "user-" + query,
		})
	}
}

func TestSnapshotWindow_RoundTripRing(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	opts := snapshotTestOptions(1000)
	src := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, opts)
	addTestEvent(src, "iphone", now.Add(-20*time.Second), 10)
	addTestEvent(src, "iphone", now.Add(-1*time.Second), 1)
	addTestEvent(src, "pixel", now.Add(-5*time.Second), 3)

	snap, err := SnapshotWindowAt(src, now)
	require.NoError(t, err)
	assert.Equal(t, windowSnapshotVersion, snap.Version)
	assert.Equal(t, int64(300), snap.WindowSeconds)
	assert.Equal(t, int64(1), snap.BucketSeconds)
	assert.Equal(t, 300, snap.BucketCount)
	assert.Equal(t, 1, snap.Shards)
	assert.Len(t, snap.Buckets, 3)

	dst := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, opts)
	restored, err := RestoreWindowAt(dst, snap, now)
	require.NoError(t, err)
	assert.Equal(t, 2, restored)
	assert.Equal(t, []QueryCount{{Query: "iphone", Count: 11}, {Query: "pixel", Count: 3}}, dst.GetTopEntries(10))

	// Восстановленное окно продолжает принимать события и вытеснять старые бакеты.
	time.Sleep(2 * time.Millisecond) // локальный TTL-кэш топа
	addTestEvent(dst, "iphone", now.Add(-1*time.Second), 1)
	assert.Equal(t, []QueryCount{{Query: "iphone", Count: 12}, {Query: "pixel", Count: 3}}, dst.GetTopEntries(10))

	// Бакет старше окна не должен попасть в снапшот.
	fresh, err := SnapshotWindowAt(dst, now.Add(5*time.Minute))
	require.NoError(t, err)
	assert.Empty(t, fresh.Buckets)
}

func TestSnapshotWindow_RoundTripSharded(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	opts := snapshotTestOptions(1000)
	src := NewShardedStorage(4, 5*time.Minute, time.Second, opts)
	queries := []string{"iphone", "pixel", "galaxy", "macbook", "ipad", "watch"}
	for i, query := range queries {
		addTestEvent(src, query, now.Add(-time.Duration(i+1)*time.Second), i+1)
	}
	expected := src.GetTopEntries(10)
	require.Len(t, expected, len(queries))

	snap, err := SnapshotWindowAt(src, now)
	require.NoError(t, err)
	assert.Equal(t, 4, snap.Shards)
	require.NotEmpty(t, snap.Buckets)
	for _, bucket := range snap.Buckets {
		assert.GreaterOrEqual(t, bucket.Shard, 0)
		assert.Less(t, bucket.Shard, 4)
	}

	dst := NewShardedStorage(4, 5*time.Minute, time.Second, opts)
	restored, err := RestoreWindowAt(dst, snap, now)
	require.NoError(t, err)
	assert.Equal(t, len(queries), restored)
	assert.Equal(t, expected, dst.GetTopEntries(10))

	// Другой шард несовместим с layout снапшота.
	other := NewShardedStorage(8, 5*time.Minute, time.Second, opts)
	_, err = RestoreWindowAt(other, snap, now)
	require.ErrorContains(t, err, "число шардов")
}

func TestRestoreWindowAt_PrunesStaleBucketsAndValidates(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	nowBucket := now.Unix() / 1
	snap := WindowSnapshot{
		Version:       windowSnapshotVersion,
		CreatedAt:     now.Add(-time.Minute),
		WindowSeconds: 300,
		BucketSeconds: 1,
		BucketCount:   300,
		Shards:        1,
		Buckets: []SnapshotBucket{
			{Shard: 0, Timestamp: nowBucket - 300, Queries: map[string]int{"expired": 5}},
			{Shard: 0, Timestamp: nowBucket - 10, Queries: map[string]int{"fresh": 2, "": 9, "x": 0}},
		},
	}
	store := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, snapshotTestOptions(1000))
	restored, err := RestoreWindowAt(store, snap, now)
	require.NoError(t, err)
	assert.Equal(t, 1, restored)
	assert.Equal(t, []QueryCount{{Query: "fresh", Count: 2}}, store.GetTopEntries(10))

	// Пустой снапшот не затирает текущее окно и ничего не восстанавливает.
	time.Sleep(2 * time.Millisecond) // локальный TTL-кэш топа
	addTestEvent(store, "keep", now, 1)
	restored, err = RestoreWindowAt(store, WindowSnapshot{
		Version:       windowSnapshotVersion,
		WindowSeconds: 300,
		BucketSeconds: 1,
		BucketCount:   300,
		Shards:        1,
		Buckets:       []SnapshotBucket{{Shard: 0, Timestamp: nowBucket - 500, Queries: map[string]int{"old": 1}}},
	}, now)
	require.NoError(t, err)
	assert.Zero(t, restored)
	assert.Equal(t, []QueryCount{{Query: "fresh", Count: 2}, {Query: "keep", Count: 1}}, store.GetTopEntries(10))

	// Несовпадение версии/параметров — ошибка, состояние не меняется.
	badVersion := snap
	badVersion.Version = 99
	_, err = RestoreWindowAt(store, badVersion, now)
	require.ErrorContains(t, err, "версия")

	badBucket := snap
	badBucket.BucketSeconds = 2
	_, err = RestoreWindowAt(store, badBucket, now)
	require.ErrorContains(t, err, "не совпадают")

	badShard := snap
	badShard.Buckets = []SnapshotBucket{{Shard: 3, Timestamp: nowBucket, Queries: map[string]int{"a": 1}}}
	_, err = RestoreWindowAt(store, badShard, now)
	require.ErrorContains(t, err, "недопустимый шард")
}

func TestRestoreWindowAt_RejectsTooManyUniqueQueries(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	nowBucket := now.Unix()
	snap := WindowSnapshot{
		Version:       windowSnapshotVersion,
		WindowSeconds: 300,
		BucketSeconds: 1,
		BucketCount:   300,
		Shards:        1,
		Buckets: []SnapshotBucket{{
			Shard:     0,
			Timestamp: nowBucket,
			Queries:   map[string]int{"a": 1, "b": 1, "c": 1},
		}},
	}
	store := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, snapshotTestOptions(2))
	_, err := RestoreWindowAt(store, snap, now)
	require.ErrorContains(t, err, "лимит")
	assert.Empty(t, store.GetTopEntries(10))
}

func TestRedisSnapshotStore_SaveLoadExpiryAndIsolation(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newRedisTestClient(t, mr)
	storeA := NewRedisSnapshotStore(client, "test-prefix", "replica-a", time.Minute)
	storeB := NewRedisSnapshotStore(client, "test-prefix", "replica-b", time.Minute)
	assert.Equal(t, "test-prefix:window:replica-a", storeA.Key())

	data, err := storeA.Load(context.Background())
	require.NoError(t, err)
	assert.Nil(t, data, "отсутствующий ключ — не ошибка")

	require.NoError(t, storeA.Save(context.Background(), []byte(`{"ok":true}`)))
	loaded, err := storeA.Load(context.Background())
	require.NoError(t, err)
	assert.JSONEq(t, `{"ok":true}`, string(loaded))

	other, err := storeB.Load(context.Background())
	require.NoError(t, err)
	assert.Nil(t, other, "снапшоты реплик изолированы по ключу")

	mr.FastForward(2 * time.Minute)
	loaded, err = storeA.Load(context.Background())
	require.NoError(t, err)
	assert.Nil(t, loaded, "снапшот истекает по TTL")

	// Спецсимволы в replica id не ломают ключ.
	weird := NewRedisSnapshotStore(client, "test", "app:1/2", time.Minute)
	assert.Equal(t, "test:window:app_1_2", weird.Key())

	// Недоступный Redis возвращает ошибку.
	mr.Close()
	require.Error(t, storeA.Save(context.Background(), []byte("x")))
	_, err = storeA.Load(context.Background())
	require.Error(t, err)
}

func TestWindowSnapshotManager_SaveRestoreAndStale(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newRedisTestClient(t, mr)
	snapStore := NewRedisSnapshotStore(client, "test", "replica-a", time.Hour)
	opts := snapshotTestOptions(1000)
	store := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, opts)
	now := time.Now()
	addTestEvent(store, "iphone", now.Add(-2*time.Second), 4)
	addTestEvent(store, "pixel", now.Add(-1*time.Second), 2)

	mgr := NewWindowSnapshotManager(store, snapStore, time.Second, discardTestLogger())
	require.NoError(t, mgr.Snapshot(context.Background()))

	restoredStore := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, opts)
	restoredMgr := NewWindowSnapshotManager(restoredStore, snapStore, time.Second, discardTestLogger())
	restored, err := restoredMgr.Restore(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 2, restored)
	assert.Equal(t, []QueryCount{{Query: "iphone", Count: 4}, {Query: "pixel", Count: 2}}, restoredStore.GetTopEntries(10))

	// Снапшот со старыми бакетами (за пределами окна) не восстанавливает данные.
	staleSnap, err := json.Marshal(WindowSnapshot{
		Version:       windowSnapshotVersion,
		CreatedAt:     now.Add(-10 * time.Minute),
		WindowSeconds: 300,
		BucketSeconds: 1,
		BucketCount:   300,
		Shards:        1,
		Buckets: []SnapshotBucket{{
			Shard:     0,
			Timestamp: now.Add(-10 * time.Minute).Unix(),
			Queries:   map[string]int{"old": 5},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, snapStore.Save(context.Background(), staleSnap))
	freshStore := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, opts)
	freshMgr := NewWindowSnapshotManager(freshStore, snapStore, time.Second, discardTestLogger())
	restored, err = freshMgr.Restore(context.Background())
	require.NoError(t, err)
	assert.Zero(t, restored)
	assert.Empty(t, freshStore.GetTopEntries(10))

	// Нет ключа — пустое восстановление без ошибки.
	assert.True(t, mr.Del(snapStore.Key()))
	restored, err = freshMgr.Restore(context.Background())
	require.NoError(t, err)
	assert.Zero(t, restored)
}

func TestSnapshotWindow_RaceWithAdds(t *testing.T) {
	opts := snapshotTestOptions(1000)
	store := NewShardedStorage(4, 5*time.Minute, time.Second, opts)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		now := time.Now()
		for i := 0; i < 200; i++ {
			select {
			case <-stop:
				return
			default:
			}
			store.Add(models.SearchEvent{
				Query:     "iphone",
				Timestamp: now.UnixMilli(),
				UserID:    "user",
			})
			snap, err := SnapshotWindowAt(store, now)
			if err != nil && !errors.Is(err, ErrSnapshotUnsupported) {
				t.Errorf("snapshot error: %v", err)
				return
			}
			_ = snap
		}
	}()
	time.Sleep(20 * time.Millisecond)
	close(stop)
	<-done
}
