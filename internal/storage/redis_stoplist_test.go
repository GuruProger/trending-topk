package storage

import (
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newRedisTestClientAddr(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		MaxRetries:   -1, // в тестах ошибки должны возвращаться сразу
		DialTimeout:  100 * time.Millisecond,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func newRedisTestClient(t *testing.T, mr *miniredis.Miniredis) *redis.Client {
	t.Helper()
	return newRedisTestClientAddr(t, mr.Addr())
}

func TestRedisStopList_CRUD(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newRedisTestClient(t, mr)
	sl := NewRedisStopList(client, "test", time.Second)

	assert.Empty(t, sl.GetAll())
	assert.False(t, sl.IsBlocked("casino"))

	require.NoError(t, sl.Add("casino"))
	require.NoError(t, sl.Add("spam"))
	require.NoError(t, sl.Add("casino")) // повторное добавление идемпотентно

	assert.True(t, sl.IsBlocked("casino"))
	assert.True(t, sl.IsBlocked("spam"))
	assert.False(t, sl.IsBlocked("allowed"))
	assert.Equal(t, []string{"casino", "spam"}, sl.GetAll())
	assert.True(t, mr.Exists("test:stoplist:words"))

	require.NoError(t, sl.Remove("casino"))
	require.NoError(t, sl.Remove("missing"))
	assert.False(t, sl.IsBlocked("casino"))
	assert.Equal(t, []string{"spam"}, sl.GetAll())
}

func TestRedisStopList_SharesStateBetweenReplicas(t *testing.T) {
	mr := miniredis.RunT(t)
	replicaA := NewRedisStopList(newRedisTestClient(t, mr), "test", time.Hour)
	replicaB := NewRedisStopList(newRedisTestClient(t, mr), "test", time.Hour)

	require.NoError(t, replicaA.Add("casino"))

	// Локальный снапшот replicaB ещё не истёк: фильтрация видит состояние
	// в пределах syncInterval (eventual consistency).
	assert.False(t, replicaB.IsBlocked("casino"))

	// GET /stoplist всегда делает свежий SMEMBERS и обновляет снапшот.
	assert.Equal(t, []string{"casino"}, replicaB.GetAll())
	assert.True(t, replicaB.IsBlocked("casino"))

	require.NoError(t, replicaA.Remove("casino"))
	assert.Equal(t, []string{}, replicaB.GetAll())
	assert.False(t, replicaB.IsBlocked("casino"))

	// При коротком syncInterval изменение с другой реплики видно на фильтрации
	// после истечения интервала.
	replicaC := NewRedisStopList(newRedisTestClient(t, mr), "test", 10*time.Millisecond)
	assert.False(t, replicaC.IsBlocked("fresh"))
	require.NoError(t, replicaA.Add("fresh"))
	time.Sleep(25 * time.Millisecond)
	assert.True(t, replicaC.IsBlocked("fresh"))
}

func TestRedisStopList_LoadsExistingDataAndFallsBackOnFailure(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.SAdd("test:stoplist:words", "preloaded")

	client := newRedisTestClient(t, mr)
	sl := NewRedisStopList(client, "test", time.Second)
	assert.True(t, sl.IsBlocked("preloaded"), "конструктор загружает существующий снапшот")

	// Недоступный Redis: запись возвращает ошибку, чтение/фильтрация работают
	// fail-open по последнему снапшоту.
	mr.Close()

	assert.Error(t, sl.Add("new-word"))
	assert.Error(t, sl.Remove("preloaded"))
	assert.True(t, sl.IsBlocked("preloaded"))
	assert.Equal(t, []string{"preloaded"}, sl.GetAll())
}

func TestRedisStopList_ConstructorWithUnavailableRedis(t *testing.T) {
	mr := miniredis.RunT(t)
	addr := mr.Addr()
	mr.Close()

	sl := NewRedisStopList(newRedisTestClientAddr(t, addr), "test", time.Second)
	require.NotNil(t, sl)
	assert.False(t, sl.IsBlocked("anything"))
	assert.Empty(t, sl.GetAll())
}

func TestRedisStopList_PrefixAndSyncDefaults(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newRedisTestClient(t, mr)

	sl := NewRedisStopList(client, "", 0)
	assert.Equal(t, "trending-topk:stoplist:words", sl.key)
	assert.Equal(t, time.Second, sl.syncInterval)

	require.NoError(t, sl.Add("word"))
	assert.True(t, mr.Exists("trending-topk:stoplist:words"))

	custom := NewRedisStopList(client, "custom:", time.Second)
	assert.Equal(t, "custom:stoplist:words", custom.key)
}

func TestRedisStopList_ConcurrentAccess(t *testing.T) {
	mr := miniredis.RunT(t)
	sl := NewRedisStopList(newRedisTestClient(t, mr), "test", 20*time.Millisecond)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				word := "word-" + string(rune('a'+g)) + "-" + string(rune('0'+i%10))
				_ = sl.Add(word)
				_ = sl.IsBlocked(word)
				_ = sl.GetAll()
				if i%5 == 0 {
					_ = sl.Remove(word)
				}
			}
		}(g)
	}
	wg.Wait()

	assert.NotEmpty(t, sl.GetAll())
}

func TestRedisStopList_GetAllRetriesWhenLocalWriteInterleaves(t *testing.T) {
	mr := miniredis.RunT(t)
	sl := NewRedisStopList(newRedisTestClient(t, mr), "test", time.Second)

	hookCalls := 0
	sl.afterSMEMBERS = func() {
		hookCalls++
		if hookCalls == 1 {
			require.NoError(t, sl.Add("local"))
		}
	}

	// Первый SMEMBERS вернул пустой список до локального SADD; устаревший
	// результат не должен затереть снапшот и ответ GetAll.
	words := sl.GetAll()
	assert.Equal(t, 2, hookCalls, "GetAll должен повторить чтение после конкурентной записи")
	assert.Equal(t, []string{"local"}, words)
	assert.True(t, sl.IsBlocked("local"), "read-your-writes должен сохраняться")
	assert.True(t, mr.Exists("test:stoplist:words"))
}

func TestRedisStopList_RefreshDoesNotOverwriteLocalWrite(t *testing.T) {
	mr := miniredis.RunT(t)
	sl := NewRedisStopList(newRedisTestClient(t, mr), "test", time.Second)

	sl.mu.Lock()
	sl.lastSync = sl.now().Add(-2 * time.Second) // форсируем refresh
	sl.mu.Unlock()

	hookCalls := 0
	sl.afterSMEMBERS = func() {
		hookCalls++
		if hookCalls == 1 {
			require.NoError(t, sl.Add("local"))
		}
	}

	assert.True(t, sl.IsBlocked("local"), "refresh со старым SMEMBERS не должен затирать локальную запись")
	assert.Equal(t, []string{"local"}, sl.sortedSnapshot())
}

func TestRedisStopList_GetAllFiltersEmptyMembers(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.SAdd("test:stoplist:words", "", "valid")

	sl := NewRedisStopList(newRedisTestClient(t, mr), "test", time.Second)
	assert.False(t, sl.IsBlocked(""))
	assert.Equal(t, []string{"valid"}, sl.GetAll())
	assert.Equal(t, []string{"valid"}, sl.GetAll())
}
