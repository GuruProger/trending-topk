package consumer

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/storage"
)

// validateAndNormalize — приватный метод, поэтому тест лежит в package consumer.

func TestValidateAndNormalize_EmptyQueryIsDropped(t *testing.T) {
	c := &KafkaConsumer{}
	counter := metrics.EventsProcessedTotal.WithLabelValues("invalid_query")
	before := counterValue(t, counter)

	event := &models.SearchEvent{Query: "", Timestamp: 123, UserID: "user-1"}
	accepted := c.validateAndNormalize(event)

	require.False(t, accepted, "событие с пустым query должно отбрасываться")
	after := counterValue(t, counter)
	assert.Equal(t, before+1, after, "должна инкрементироваться метрика invalid_query")
}

// counterValue читает текущее значение Prometheus-счетчика без prometheus/testutil,
// чтобы не тянуть в go.sum дополнительные тестовые зависимости.
func counterValue(t *testing.T, counter prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, counter.Write(&m))
	return m.GetCounter().GetValue()
}

func TestValidateAndNormalize_InvalidTimestampIsReplacedWithNow(t *testing.T) {
	for _, ts := range []int64{0, -1, -1_000_000} {
		t.Run(strconv.FormatInt(ts, 10), func(t *testing.T) {
			c := &KafkaConsumer{}
			before := time.Now().UnixMilli()

			event := &models.SearchEvent{Query: "iphone", Timestamp: ts, UserID: "user-1"}
			require.True(t, c.validateAndNormalize(event))

			after := time.Now().UnixMilli()
			assert.GreaterOrEqual(t, event.Timestamp, before)
			assert.LessOrEqual(t, event.Timestamp, after)
		})
	}
}

func TestValidateAndNormalize_EmptyUserIDStaysEmpty(t *testing.T) {
	c := &KafkaConsumer{}

	event := &models.SearchEvent{Query: "iphone", Timestamp: 123, UserID: ""}
	require.True(t, c.validateAndNormalize(event))

	assert.Empty(t, event.UserID, "пустой user_id не должен заменяться синтетическим уникальным ID")
}

func TestValidateAndNormalize_FutureTimestampIsClampedToNow(t *testing.T) {
	c := &KafkaConsumer{}

	before := time.Now().UnixMilli()
	event := &models.SearchEvent{
		Query:     "iphone",
		Timestamp: time.Now().Add(365 * 24 * time.Hour).UnixMilli(),
		UserID:    "user-1",
	}
	require.True(t, c.validateAndNormalize(event))
	after := time.Now().UnixMilli()

	assert.GreaterOrEqual(t, event.Timestamp, before, "timestamp из будущего должен клампиться к текущему времени")
	assert.LessOrEqual(t, event.Timestamp, after)

	// Небольшое опережение в пределах допустимого skew сохраняется как есть.
	skewed := time.Now().Add(30 * time.Second).UnixMilli()
	event2 := &models.SearchEvent{Query: "iphone", Timestamp: skewed, UserID: "user-1"}
	require.True(t, c.validateAndNormalize(event2))
	assert.Equal(t, skewed, event2.Timestamp)
}

func TestValidateAndNormalize_ValidEventIsUnchanged(t *testing.T) {
	c := &KafkaConsumer{}

	const (
		query = "iphone"
		ts    = int64(1_700_000_000_000)
		user  = "user-1"
	)
	event := &models.SearchEvent{Query: query, Timestamp: ts, UserID: user}
	require.True(t, c.validateAndNormalize(event))

	assert.Equal(t, query, event.Query)
	assert.Equal(t, ts, event.Timestamp)
	assert.Equal(t, user, event.UserID)
}

func TestKafkaConsumer_DeduplicatesEventID(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store}
	WithDedupCacheSize(100)(c)

	duplicateCounter := metrics.EventsProcessedTotal.WithLabelValues("duplicate")
	before := counterValue(t, duplicateCounter)

	msg := []byte(`{"event_id":"evt-1","query":"iphone","timestamp":1716800000000,"user_id":"u1"}`)
	c.handleMessage(msg)
	c.handleMessage(msg)

	assert.Len(t, store.snapshot(), 1)
	assert.Equal(t, before+1, counterValue(t, duplicateCounter))
}

func TestKafkaConsumer_WithoutEventIDDoesNotDeduplicate(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store}
	WithDedupCacheSize(100)(c)

	msg := []byte(`{"query":"iphone","timestamp":1716800000000,"user_id":"u1"}`)
	c.handleMessage(msg)
	c.handleMessage(msg)

	assert.Len(t, store.snapshot(), 2)
}

func TestKafkaConsumer_DedupCacheEvictsOldest(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store}
	WithDedupCacheSize(2)(c)

	for _, id := range []string{"evt-1", "evt-2", "evt-3", "evt-1"} {
		c.handleMessage([]byte(`{"event_id":"` + id + `","query":"iphone","timestamp":1716800000000,"user_id":"u1"}`))
	}

	assert.Len(t, store.snapshot(), 4, "вытесненный event_id может быть обработан повторно")
}

func TestNewKafkaConsumer_WiresStartOffset(t *testing.T) {
	c := NewKafkaConsumer([]string{"127.0.0.1:9092"}, "search_events", "trending_service", kafka.FirstOffset, nil)
	require.NotNil(t, c)

	assert.Equal(t, kafka.FirstOffset, c.reader.(*kafka.Reader).Config().StartOffset)
	assert.NotNil(t, c.dedup)
}

// recordingStorage записывает события, дошедшие до storage.Add.
type recordingStorage struct {
	mu       sync.Mutex
	events   []models.SearchEvent
	stopList *storage.StopList
}

func newRecordingStorage() *recordingStorage {
	return &recordingStorage{stopList: storage.NewStopList()}
}

func (r *recordingStorage) Add(event models.SearchEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *recordingStorage) GetTop(int) []string { return nil }

func (r *recordingStorage) GetTopEntries(int) []storage.QueryCount { return nil }

func (r *recordingStorage) GetStopList() storage.StopListStore { return r.stopList }

func (r *recordingStorage) snapshot() []models.SearchEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]models.SearchEvent(nil), r.events...)
}

func TestHandleMessage_InvalidJSONIsCountedAndSkipped(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store}

	counter := metrics.EventsProcessedTotal.WithLabelValues("invalid_json")
	before := counterValue(t, counter)

	c.handleMessage([]byte("{not json"))

	assert.Equal(t, before+1, counterValue(t, counter))
	assert.Empty(t, store.snapshot())
}

func TestHandleMessage_EmptyQueryIsSkipped(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store}

	c.handleMessage([]byte(`{"query":"","timestamp":1716800000000,"user_id":"u1"}`))

	assert.Empty(t, store.snapshot())
}

func TestHandleMessage_DeliversNormalizedEvent(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store}
	before := time.Now().UnixMilli()

	c.handleMessage([]byte(`{"query":"iphone 17","timestamp":0,"user_id":"u1"}`))
	after := time.Now().UnixMilli()

	events := store.snapshot()
	require.Len(t, events, 1)
	assert.Equal(t, "iphone 17", events[0].Query)
	assert.Equal(t, "u1", events[0].UserID)
	assert.GreaterOrEqual(t, events[0].Timestamp, before)
	assert.LessOrEqual(t, events[0].Timestamp, after)
}

func TestHandleMessage_ClampsFutureTimestamp(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store}
	future := time.Now().Add(365 * 24 * time.Hour).UnixMilli()
	before := time.Now().UnixMilli()

	c.handleMessage([]byte(`{"query":"future","timestamp":` + strconv.FormatInt(future, 10) + `,"user_id":"u1"}`))
	after := time.Now().UnixMilli()

	events := store.snapshot()
	require.Len(t, events, 1)
	assert.GreaterOrEqual(t, events[0].Timestamp, before)
	assert.LessOrEqual(t, events[0].Timestamp, after)
}

type readStep struct {
	msg   kafka.Message
	err   error
	block bool
}

type fakeReader struct {
	mu        sync.Mutex
	steps     []readStep
	commits   []kafka.Message
	commitErr error
	stats     kafka.ReaderStats
	closed    atomic.Bool
}

func (f *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	f.mu.Lock()
	if len(f.steps) > 0 {
		step := f.steps[0]
		f.steps = f.steps[1:]
		f.mu.Unlock()
		if step.block {
			<-ctx.Done()
			return kafka.Message{}, ctx.Err()
		}
		return step.msg, step.err
	}
	f.mu.Unlock()
	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}

func (f *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.commitErr != nil {
		return f.commitErr
	}
	f.commits = append(f.commits, msgs...)
	return nil
}

func (f *fakeReader) Stats() kafka.ReaderStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}

func (f *fakeReader) commitSnapshot() []kafka.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]kafka.Message(nil), f.commits...)
}

func (f *fakeReader) Close() error {
	f.closed.Store(true)
	return nil
}

func TestKafkaConsumer_StartProcessesMessagesAndStopsOnCancel(t *testing.T) {
	store := newRecordingStorage()
	reader := &fakeReader{steps: []readStep{
		{msg: kafka.Message{Value: []byte("{broken")}},
		{err: errors.New("temporary broker error")},
		{msg: kafka.Message{Value: []byte(`{"query":"iphone","timestamp":1716800000000,"user_id":"u1"}`)}},
		{block: true},
	}}
	c := &KafkaConsumer{reader: reader, storage: store}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Start(ctx) }()

	require.Eventually(t, func() bool { return len(store.snapshot()) == 1 }, time.Second, 5*time.Millisecond)
	cancel()

	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Start не завершился после отмены контекста")
	}

	events := store.snapshot()
	require.Len(t, events, 1)
	assert.Equal(t, "iphone", events[0].Query)
	assert.Len(t, reader.commitSnapshot(), 2, "offset коммитится после каждого обработанного сообщения")
}

func TestKafkaConsumer_StopClosesReader(t *testing.T) {
	reader := &fakeReader{}
	c := &KafkaConsumer{reader: reader, storage: newRecordingStorage()}

	require.NoError(t, c.Stop())
	assert.True(t, reader.closed.Load())
}

func TestKafkaConsumer_DedupMetrics(t *testing.T) {
	store := newRecordingStorage()
	c := &KafkaConsumer{storage: store}
	WithDedupCacheSize(10)(c)

	hitsCounter := metrics.DedupCacheHitsTotal
	missesCounter := metrics.DedupCacheMissesTotal
	hitsBefore := counterValue(t, hitsCounter)
	missesBefore := counterValue(t, missesCounter)

	msg := []byte(`{"event_id":"metric-evt-1","query":"iphone","timestamp":1716800000000,"user_id":"u1"}`)
	c.handleMessage(msg)
	c.handleMessage(msg)

	assert.Equal(t, missesBefore+1, counterValue(t, missesCounter))
	assert.Equal(t, hitsBefore+1, counterValue(t, hitsCounter))

	var gauge dto.Metric
	require.NoError(t, metrics.DedupCacheSize.Write(&gauge))
	assert.Equal(t, float64(1), gauge.GetGauge().GetValue())
}

type orderedDedup struct {
	mu          sync.Mutex
	checks      []string
	remembers   []string
	checkErr    error
	rememberErr error
}

func (d *orderedDedup) Check(_ context.Context, eventID string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.checks = append(d.checks, eventID)
	return false, d.checkErr
}

func (d *orderedDedup) Remember(_ context.Context, eventID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.remembers = append(d.remembers, eventID)
	return d.rememberErr
}

func (d *orderedDedup) snapshot() (checks, remembers []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.checks...), append([]string(nil), d.remembers...)
}

func TestKafkaConsumer_RemembersEventIDOnlyAfterCommit(t *testing.T) {
	msg := kafka.Message{Value: []byte(`{"event_id":"evt-order","query":"iphone","timestamp":1716800000000,"user_id":"u1"}`)}
	store := newRecordingStorage()
	dedup := &orderedDedup{}
	reader := &fakeReader{steps: []readStep{{msg: msg}, {block: true}}}
	c := &KafkaConsumer{reader: reader, storage: store, dedup: dedup}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Start(ctx) }()

	require.Eventually(t, func() bool {
		_, remembers := dedup.snapshot()
		return len(remembers) == 1
	}, time.Second, 5*time.Millisecond)
	assert.Len(t, store.snapshot(), 1)
	assert.Len(t, reader.commitSnapshot(), 1)
	checks, remembers := dedup.snapshot()
	assert.Equal(t, []string{"evt-order"}, checks)
	assert.Equal(t, []string{"evt-order"}, remembers)

	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Start не завершился после отмены контекста")
	}
}

func TestKafkaConsumer_DoesNotRememberEventIDWhenCommitFails(t *testing.T) {
	msg := kafka.Message{Value: []byte(`{"event_id":"evt-commit-fail","query":"iphone","timestamp":1716800000000,"user_id":"u1"}`)}
	store := newRecordingStorage()
	dedup := &orderedDedup{}
	reader := &fakeReader{
		steps:     []readStep{{msg: msg}},
		commitErr: errors.New("commit failed"),
	}
	c := &KafkaConsumer{reader: reader, storage: store, dedup: dedup}

	err := c.Start(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "commit offset")
	assert.Len(t, store.snapshot(), 1)
	checks, remembers := dedup.snapshot()
	assert.Equal(t, []string{"evt-commit-fail"}, checks)
	assert.Empty(t, remembers, "при ошибке commit offset event_id не должен запоминаться")
}

func TestKafkaConsumer_RememberErrorIsFailOpen(t *testing.T) {
	msg := kafka.Message{Value: []byte(`{"event_id":"evt-rem-fail","query":"iphone","timestamp":1716800000000,"user_id":"u1"}`)}
	store := newRecordingStorage()
	dedup := &orderedDedup{rememberErr: errors.New("redis down")}
	reader := &fakeReader{steps: []readStep{{msg: msg}, {block: true}}}
	c := &KafkaConsumer{reader: reader, storage: store, dedup: dedup}

	before := counterValue(t, metrics.DedupErrorsTotal)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Start(ctx) }()

	require.Eventually(t, func() bool {
		_, remembers := dedup.snapshot()
		return len(remembers) == 1
	}, time.Second, 5*time.Millisecond)
	assert.Equal(t, before+1, counterValue(t, metrics.DedupErrorsTotal))
	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Start не завершился после отмены контекста")
	}
}
