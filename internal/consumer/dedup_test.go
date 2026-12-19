package consumer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

func newTestRedisClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		MaxRetries:   -1,
		DialTimeout:  100 * time.Millisecond,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestLocalDedup_CheckAndRemember(t *testing.T) {
	d := NewLocalDedup(2)
	ctx := context.Background()

	dup, err := d.Check(ctx, "evt-1")
	require.NoError(t, err)
	assert.False(t, dup)

	require.NoError(t, d.Remember(ctx, "evt-1"))
	dup, err = d.Check(ctx, "evt-1")
	require.NoError(t, err)
	assert.True(t, dup)

	// Вытеснение LRU: третий event_id вытесняет первый.
	for _, id := range []string{"evt-2", "evt-3"} {
		require.NoError(t, d.Remember(ctx, id))
	}
	dup, err = d.Check(ctx, "evt-1")
	require.NoError(t, err)
	assert.False(t, dup, "вытесненный event_id должен обрабатываться заново")
	assert.Equal(t, 2, d.Len())
}

func TestRedisDedup_DuplicateAcrossReplicasAndRestart(t *testing.T) {
	mr := miniredis.RunT(t)
	replicaA := NewRedisDedup(newTestRedisClient(t, mr.Addr()), "test-prefix", time.Minute)
	replicaB := NewRedisDedup(newTestRedisClient(t, mr.Addr()), "test-prefix", time.Minute)
	ctx := context.Background()

	dup, err := replicaA.Check(ctx, "evt-42")
	require.NoError(t, err)
	assert.False(t, dup)
	require.NoError(t, replicaA.Remember(ctx, "evt-42"))

	dup, err = replicaB.Check(ctx, "evt-42")
	require.NoError(t, err)
	assert.True(t, dup, "другая реплика должна видеть event_id через Redis")

	keys := mr.Keys()
	require.Len(t, keys, 1)
	assert.Contains(t, keys[0], "test-prefix:dedup:")
	assert.NotContains(t, keys[0], "evt-42", "ключ хешируется, длина event_id не влияет")
	assert.Positive(t, mr.TTL(keys[0]))
}

func TestRedisDedup_DefaultsAndClose(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	d := NewRedisDedup(client, "   ", 0)
	assert.Equal(t, "trending-topk:dedup:", d.prefix)
	assert.Equal(t, defaultDedupTTL, d.ttl)
	require.NoError(t, d.Close())

	// Недоступный Redis возвращает ошибку (consumer обработает её fail-open).
	dClose := NewRedisDedup(newTestRedisClient(t, mr.Addr()), "test", time.Minute)
	mr.Close()
	_, err := dClose.Check(context.Background(), "evt")
	require.Error(t, err)
	require.Error(t, dClose.Remember(context.Background(), "evt"))
}

func TestRedisDedup_TTLExpires(t *testing.T) {
	mr := miniredis.RunT(t)
	d := NewRedisDedup(newTestRedisClient(t, mr.Addr()), "test", time.Minute)
	ctx := context.Background()

	dup, err := d.Check(ctx, "evt-ttl")
	require.NoError(t, err)
	assert.False(t, dup)
	require.NoError(t, d.Remember(ctx, "evt-ttl"))

	mr.FastForward(2 * time.Minute)
	dup, err = d.Check(ctx, "evt-ttl")
	require.NoError(t, err)
	assert.False(t, dup, "после истечения TTL повторный event_id обрабатывается заново")
}

func TestKafkaConsumer_RedisDedupAcrossConsumers(t *testing.T) {
	mr := miniredis.RunT(t)
	msg := []byte(`{"event_id":"shared-evt","query":"iphone","timestamp":1716800000000,"user_id":"u1"}`)

	storeA := newRecordingStorage()
	cA := &KafkaConsumer{storage: storeA}
	WithDedupStore(NewRedisDedup(newTestRedisClient(t, mr.Addr()), "test", time.Minute))(cA)

	storeB := newRecordingStorage()
	cB := &KafkaConsumer{storage: storeB}
	WithDedupStore(NewRedisDedup(newTestRedisClient(t, mr.Addr()), "test", time.Minute))(cB)

	require.NoError(t, cA.handleMessage(msg))
	require.NoError(t, cB.handleMessage(msg))

	assert.Len(t, storeA.snapshot(), 1)
	assert.Empty(t, storeB.snapshot(), "дубль event_id после рестарта/на другой реплике не должен доходить до storage")
}

type failingDedup struct {
	err error
}

func (f failingDedup) Check(context.Context, string) (bool, error) {
	return false, f.err
}

func (f failingDedup) Remember(context.Context, string) error {
	return f.err
}

func TestKafkaConsumer_DedupFailureIsFailOpen(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store, dedup: failingDedup{err: errors.New("redis down")}}
	before := counterValue(t, metrics.DedupErrorsTotal)

	require.NoError(t, c.handleMessage([]byte(`{"event_id":"evt-fail","query":"iphone","timestamp":1716800000000}`)))

	assert.Len(t, store.snapshot(), 1, "при ошибке dedup событие обрабатывается (fail-open)")
	assert.Equal(t, before+2, counterValue(t, metrics.DedupErrorsTotal), "ошибка Check и последующая ошибка Remember обе учитываются")
}

func TestKafkaConsumer_StopClosesDedup(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	d := NewRedisDedup(client, "test", time.Minute)
	c := &KafkaConsumer{reader: &fakeReader{}, storage: newRecordingStorage(), dedup: d}

	require.NoError(t, c.Stop())
	mr.Close()
	err := d.Remember(context.Background(), "after-stop")
	assert.Error(t, err, "клиент дедупликации должен быть закрыт вместе с consumer")
}
