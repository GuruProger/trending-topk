package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

type recordingDLQ struct {
	mu      sync.Mutex
	records []DeadLetter
	err     error
}

func (r *recordingDLQ) Publish(_ context.Context, record DeadLetter) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	r.records = append(r.records, record)
	return nil
}

func (r *recordingDLQ) snapshot() []DeadLetter {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]DeadLetter(nil), r.records...)
}

func TestHandleMessage_PoisonMessagesGoToDLQ(t *testing.T) {
	store := newRecordingStorage()
	dlq := &recordingDLQ{}
	c := &KafkaConsumer{storage: store, dlq: dlq}

	invalidJSONBefore := counterValue(t, metrics.DLQMessagesTotal.WithLabelValues("invalid_json"))
	invalidQueryBefore := counterValue(t, metrics.DLQMessagesTotal.WithLabelValues("invalid_query"))

	rawInvalid := []byte("{broken \xff")
	msg := kafka.Message{
		Topic:     "search_events",
		Partition: 2,
		Offset:    17,
		Value:     rawInvalid,
	}
	_, err := c.handleMessageContext(context.Background(), msg)
	require.NoError(t, err)
	require.NoError(t, c.handleMessage([]byte(`{"query":"","user_id":"u1"}`)))

	records := dlq.snapshot()
	require.Len(t, records, 2)

	assert.Equal(t, "invalid_json", records[0].Reason)
	assert.Equal(t, "search_events", records[0].SourceTopic)
	assert.Equal(t, 2, records[0].SourcePartition)
	assert.Equal(t, int64(17), records[0].SourceOffset)
	assert.Equal(t, rawInvalid, records[0].Payload, "исходные байты должны сохраняться без потерь")
	assert.NotEmpty(t, records[0].Error)
	assert.WithinDuration(t, time.Now(), records[0].FailedAt, 5*time.Second)

	assert.Equal(t, "invalid_query", records[1].Reason)
	assert.Equal(t, "query is empty", records[1].Error)
	assert.Equal(t, []byte(`{"query":"","user_id":"u1"}`), records[1].Payload)

	assert.Empty(t, store.snapshot(), "poison-сообщения не должны попадать в storage")
	assert.Equal(t, invalidJSONBefore+1, counterValue(t, metrics.DLQMessagesTotal.WithLabelValues("invalid_json")))
	assert.Equal(t, invalidQueryBefore+1, counterValue(t, metrics.DLQMessagesTotal.WithLabelValues("invalid_query")))
}

func TestKafkaConsumer_StartDoesNotCommitWhenDLQFails(t *testing.T) {
	dlqErr := errors.New("dlq unavailable")
	dlq := &recordingDLQ{err: dlqErr}
	reader := &fakeReader{steps: []readStep{{
		msg: kafka.Message{Topic: "search_events", Partition: 0, Offset: 5, Value: []byte("{broken")},
	}}}
	c := &KafkaConsumer{reader: reader, storage: newRecordingStorage(), dlq: dlq}

	publishErrBefore := counterValue(t, metrics.DLQPublishErrorsTotal)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Start(ctx)

	require.Error(t, err)
	assert.ErrorIs(t, err, dlqErr)
	assert.Contains(t, err.Error(), "DLQ publish (invalid_json)")
	assert.Equal(t, publishErrBefore+1, counterValue(t, metrics.DLQPublishErrorsTotal))
	assert.Empty(t, reader.commitSnapshot(), "offset не коммитится, если DLQ-публикация не удалась")
}

func TestKafkaConsumer_StartCommitsAfterDLQPublish(t *testing.T) {
	dlq := &recordingDLQ{}
	msg := kafka.Message{Topic: "search_events", Partition: 1, Offset: 9, Value: []byte("{broken")}
	reader := &fakeReader{steps: []readStep{{msg: msg}, {block: true}}}
	c := &KafkaConsumer{reader: reader, storage: newRecordingStorage(), dlq: dlq}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Start(ctx) }()

	require.Eventually(t, func() bool { return len(reader.commitSnapshot()) == 1 }, time.Second, 5*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Start не завершился после отмены контекста")
	}

	require.Len(t, dlq.snapshot(), 1)
	assert.Equal(t, int64(9), reader.commitSnapshot()[0].Offset)
}

type failingCommitReader struct {
	fakeReader
	commitErr error
	attempts  int
}

func (f *failingCommitReader) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	f.mu.Lock()
	f.attempts++
	f.mu.Unlock()
	return f.commitErr
}

func TestKafkaConsumer_CommitRetriesAndFails(t *testing.T) {
	commitErr := errors.New("commit failed")
	reader := &fakeReader{commitErr: commitErr}
	c := &KafkaConsumer{reader: reader, storage: newRecordingStorage()}

	err := c.commitMessage(context.Background(), kafka.Message{Offset: 1})
	require.Error(t, err)
	assert.ErrorIs(t, err, commitErr)

	reader.mu.Lock()
	assert.Empty(t, reader.commits)
	reader.mu.Unlock()
}

func TestKafkaConsumer_CommitStopsOnContextCancel(t *testing.T) {
	// Сначала успешная попытка не нужна: проверяем прерывание между ретраями.
	reader := &failingCommitReader{fakeReader: fakeReader{}, commitErr: errors.New("temporary")}
	c := &KafkaConsumer{reader: reader, storage: newRecordingStorage()}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	err := c.commitMessage(ctx, kafka.Message{Offset: 1})
	require.Error(t, err)
	reader.mu.Lock()
	attempts := reader.attempts
	reader.mu.Unlock()
	assert.GreaterOrEqual(t, attempts, 1)
	assert.LessOrEqual(t, attempts, commitRetryAttempts)
}

func gaugeMetricValue(t *testing.T, g interface{ Write(*dto.Metric) error }) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, g.Write(&m))
	return m.GetGauge().GetValue()
}

func TestKafkaConsumer_UpdateStatsMetrics(t *testing.T) {
	c := &KafkaConsumer{}

	fetchesBefore := counterValue(t, metrics.KafkaConsumerFetchesTotal)
	errorsBefore := counterValue(t, metrics.KafkaConsumerFetchErrorsTotal)
	rebalancesBefore := counterValue(t, metrics.KafkaConsumerRebalancesTotal)
	messagesBefore := counterValue(t, metrics.KafkaConsumerMessagesTotal)

	c.updateStatsMetrics(kafka.ReaderStats{
		Lag:           42,
		QueueLength:   7,
		QueueCapacity: 100,
		Fetches:       3,
		Errors:        1,
		Rebalances:    2,
		Messages:      11,
	})

	assert.Equal(t, float64(42), gaugeMetricValue(t, metrics.KafkaConsumerLagMessages))
	assert.Equal(t, float64(7), gaugeMetricValue(t, metrics.KafkaConsumerQueueLength))
	assert.Equal(t, float64(100), gaugeMetricValue(t, metrics.KafkaConsumerQueueCapacity))
	assert.Equal(t, fetchesBefore+3, counterValue(t, metrics.KafkaConsumerFetchesTotal))
	assert.Equal(t, errorsBefore+1, counterValue(t, metrics.KafkaConsumerFetchErrorsTotal))
	assert.Equal(t, rebalancesBefore+2, counterValue(t, metrics.KafkaConsumerRebalancesTotal))
	assert.Equal(t, messagesBefore+11, counterValue(t, metrics.KafkaConsumerMessagesTotal))

	// Нулевые/отрицательные значения не должны менять счётчики.
	c.updateStatsMetrics(kafka.ReaderStats{Lag: 0, QueueLength: 0})
	assert.Equal(t, fetchesBefore+3, counterValue(t, metrics.KafkaConsumerFetchesTotal))
	assert.Equal(t, float64(0), gaugeMetricValue(t, metrics.KafkaConsumerLagMessages))
}

type fakeDLQWriter struct {
	mu       sync.Mutex
	messages []kafka.Message
	err      error
	closed   bool
}

func (w *fakeDLQWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	w.messages = append(w.messages, msgs...)
	return nil
}

func (w *fakeDLQWriter) Close() error {
	w.closed = true
	return nil
}

func TestKafkaDLQPublisher_PublishAndClose(t *testing.T) {
	writer := &fakeDLQWriter{}
	publisher := newKafkaDLQPublisherWithWriter(writer)

	record := DeadLetter{
		Reason:          "invalid_json",
		Error:           "bad json",
		SourceTopic:     "search_events",
		SourcePartition: 3,
		SourceOffset:    99,
		FailedAt:        time.Now().UTC().Truncate(time.Millisecond),
		Payload:         []byte{0xff, 0x00, 'x'},
	}
	require.NoError(t, publisher.Publish(context.Background(), record))

	require.Len(t, writer.messages, 1)
	assert.Equal(t, "invalid_json", string(writer.messages[0].Key))
	var got DeadLetter
	require.NoError(t, json.Unmarshal(writer.messages[0].Value, &got))
	assert.Equal(t, record.Reason, got.Reason)
	assert.Equal(t, record.SourceOffset, got.SourceOffset)
	assert.Equal(t, record.Payload, got.Payload)

	require.NoError(t, publisher.Close())
	assert.True(t, writer.closed)
}

func TestKafkaDLQPublisher_WriteErrorAndNilCloser(t *testing.T) {
	writer := &fakeDLQWriter{err: errors.New("broker down")}
	publisher := newKafkaDLQPublisherWithWriter(writer)
	err := publisher.Publish(context.Background(), DeadLetter{Reason: "invalid_json"})
	require.Error(t, err)
	assert.ErrorIs(t, err, writer.err)

	// writer без Close не должен паниковать при Close.
	noCloser := &struct{ dlqMessageWriter }{dlqMessageWriter: writer}
	p := newKafkaDLQPublisherWithWriter(noCloser)
	require.NoError(t, p.Close())
}
