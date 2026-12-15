package consumer

import (
	"strconv"
	"testing"
	"time"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func TestNewKafkaConsumer_WiresStartOffset(t *testing.T) {
	c := NewKafkaConsumer([]string{"127.0.0.1:9092"}, "search_events", "trending_service", kafka.FirstOffset, nil)
	require.NotNil(t, c)

	assert.Equal(t, kafka.FirstOffset, c.reader.Config().StartOffset)
}
