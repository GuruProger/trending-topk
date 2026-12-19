package consumer

import (
	"context"
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

type fakeLagClient struct {
	metaResp  *kafka.MetadataResponse
	metaErr   error
	listResp  *kafka.ListOffsetsResponse
	listErr   error
	fetchResp *kafka.OffsetFetchResponse
	fetchErr  error

	lastListReq  *kafka.ListOffsetsRequest
	lastFetchReq *kafka.OffsetFetchRequest
}

func (f *fakeLagClient) Metadata(_ context.Context, _ *kafka.MetadataRequest) (*kafka.MetadataResponse, error) {
	return f.metaResp, f.metaErr
}

func (f *fakeLagClient) ListOffsets(_ context.Context, req *kafka.ListOffsetsRequest) (*kafka.ListOffsetsResponse, error) {
	f.lastListReq = req
	return f.listResp, f.listErr
}

func (f *fakeLagClient) OffsetFetch(_ context.Context, req *kafka.OffsetFetchRequest) (*kafka.OffsetFetchResponse, error) {
	f.lastFetchReq = req
	return f.fetchResp, f.fetchErr
}

func lagTestClient() *fakeLagClient {
	return &fakeLagClient{
		metaResp: &kafka.MetadataResponse{
			Topics: []kafka.Topic{{
				Name: "search_events",
				Partitions: []kafka.Partition{
					{ID: 2}, {ID: 0}, {ID: 1},
				},
			}},
		},
		listResp: &kafka.ListOffsetsResponse{
			Topics: map[string][]kafka.PartitionOffsets{
				"search_events": {
					{Partition: 0, LastOffset: 100},
					{Partition: 1, LastOffset: 50},
					{Partition: 2, LastOffset: 200},
				},
			},
		},
		fetchResp: &kafka.OffsetFetchResponse{
			Topics: map[string][]kafka.OffsetFetchPartition{
				"search_events": {
					{Partition: 0, CommittedOffset: 90},
					{Partition: 1, CommittedOffset: -1},
					{Partition: 2, CommittedOffset: 250},
				},
			},
		},
	}
}

func TestKafkaLagSource_PartitionLagExactPerPartition(t *testing.T) {
	client := lagTestClient()
	src := newKafkaLagSourceWithClient(client, kafka.TCP("kafka:9092"), "search_events", "trending_service", kafka.LastOffset)

	lags, err := src.PartitionLag(context.Background())
	require.NoError(t, err)
	require.Len(t, lags, 3)

	assert.Equal(t, PartitionLag{Topic: "search_events", Partition: 0, HighWatermark: 100, CommittedOffset: 90, Lag: 10}, lags[0])
	// Партиция без committed offset при LastOffset: читаем только новые -> lag 0.
	assert.Equal(t, PartitionLag{Topic: "search_events", Partition: 1, HighWatermark: 50, CommittedOffset: -1, Lag: 0}, lags[1])
	// committed > high watermark (аномалия метаданных) клампится к 0.
	assert.Equal(t, PartitionLag{Topic: "search_events", Partition: 2, HighWatermark: 200, CommittedOffset: 250, Lag: 0}, lags[2])

	// Запросы ListOffsets и OffsetFetch содержат все партиции по возрастанию.
	require.NotNil(t, client.lastListReq)
	require.Contains(t, client.lastListReq.Topics, "search_events")
	requests := client.lastListReq.Topics["search_events"]
	require.Len(t, requests, 3)
	assert.Equal(t, 0, requests[0].Partition)
	assert.Equal(t, 1, requests[1].Partition)
	assert.Equal(t, 2, requests[2].Partition)
	assert.Equal(t, kafka.LastOffset, requests[0].Timestamp)
	require.NotNil(t, client.lastFetchReq)
	assert.Equal(t, "trending_service", client.lastFetchReq.GroupID)
	assert.Equal(t, []int{0, 1, 2}, client.lastFetchReq.Topics["search_events"])
}

func TestKafkaLagSource_FirstOffsetCountsUncommittedLag(t *testing.T) {
	client := lagTestClient()
	src := newKafkaLagSourceWithClient(client, kafka.TCP("kafka:9092"), "search_events", "trending_service", kafka.FirstOffset)

	lags, err := src.PartitionLag(context.Background())
	require.NoError(t, err)
	require.Len(t, lags, 3)
	assert.Equal(t, int64(50), lags[1].Lag, "без committed offset при чтении с начала lag равен high watermark")
}

func TestKafkaLagSource_Errors(t *testing.T) {
	t.Run("metadata error", func(t *testing.T) {
		client := lagTestClient()
		client.metaErr = errors.New("broker down")
		src := newKafkaLagSourceWithClient(client, nil, "search_events", "g", kafka.LastOffset)
		_, err := src.PartitionLag(context.Background())
		require.ErrorContains(t, err, "metadata search_events")
	})

	t.Run("no partitions", func(t *testing.T) {
		client := lagTestClient()
		client.metaResp = &kafka.MetadataResponse{}
		src := newKafkaLagSourceWithClient(client, nil, "search_events", "g", kafka.LastOffset)
		_, err := src.PartitionLag(context.Background())
		require.ErrorContains(t, err, "no partitions")
	})

	t.Run("list offsets error", func(t *testing.T) {
		client := lagTestClient()
		client.listErr = errors.New("timeout")
		src := newKafkaLagSourceWithClient(client, nil, "search_events", "g", kafka.LastOffset)
		_, err := src.PartitionLag(context.Background())
		require.ErrorContains(t, err, "list offsets")
	})

	t.Run("partition list error", func(t *testing.T) {
		client := lagTestClient()
		client.listResp.Topics["search_events"][0].Error = errors.New("leader not available")
		src := newKafkaLagSourceWithClient(client, nil, "search_events", "g", kafka.LastOffset)
		_, err := src.PartitionLag(context.Background())
		require.ErrorContains(t, err, "search_events[0]")
	})

	t.Run("offset fetch error", func(t *testing.T) {
		client := lagTestClient()
		client.fetchErr = errors.New("group coordinator not available")
		src := newKafkaLagSourceWithClient(client, nil, "search_events", "g", kafka.LastOffset)
		_, err := src.PartitionLag(context.Background())
		require.ErrorContains(t, err, "offset fetch")
	})

	t.Run("offset fetch response error", func(t *testing.T) {
		client := lagTestClient()
		client.fetchResp.Error = errors.New("not coordinator")
		src := newKafkaLagSourceWithClient(client, nil, "search_events", "g", kafka.LastOffset)
		_, err := src.PartitionLag(context.Background())
		require.ErrorContains(t, err, "not coordinator")
	})

	t.Run("partition fetch error", func(t *testing.T) {
		client := lagTestClient()
		client.fetchResp.Topics["search_events"][1].Error = errors.New("unknown member")
		src := newKafkaLagSourceWithClient(client, nil, "search_events", "g", kafka.LastOffset)
		_, err := src.PartitionLag(context.Background())
		require.ErrorContains(t, err, "search_events[1]")
	})
}

type stubLagSource struct {
	lags []PartitionLag
	err  error
}

func (s stubLagSource) PartitionLag(context.Context) ([]PartitionLag, error) {
	return s.lags, s.err
}

func TestKafkaConsumer_ReportPartitionLagUpdatesMetrics(t *testing.T) {
	src := newKafkaLagSourceWithClient(lagTestClient(), nil, "search_events", "trending_service", kafka.LastOffset)
	c := &KafkaConsumer{lagSource: src}

	c.reportPartitionLag(context.Background())

	assert.Equal(t, float64(10), gaugeMetricValue(t, metrics.KafkaPartitionLagMessages.WithLabelValues("search_events", "0")))
	assert.Equal(t, float64(0), gaugeMetricValue(t, metrics.KafkaPartitionLagMessages.WithLabelValues("search_events", "1")))
	assert.Equal(t, float64(100), gaugeMetricValue(t, metrics.KafkaPartitionHighWatermark.WithLabelValues("search_events", "0")))
	assert.Equal(t, float64(90), gaugeMetricValue(t, metrics.KafkaPartitionCommittedOffset.WithLabelValues("search_events", "0")))
	assert.Equal(t, float64(-1), gaugeMetricValue(t, metrics.KafkaPartitionCommittedOffset.WithLabelValues("search_events", "1")))
	assert.Equal(t, float64(10), gaugeMetricValue(t, metrics.KafkaConsumerLagMessages),
		"consumer lag становится суммой точных per-partition lag")
}

func TestKafkaConsumer_ReportPartitionLagErrorKeepsFallbackAndCounts(t *testing.T) {
	// Сначала выставляем fallback из Reader.Stats().
	c := &KafkaConsumer{}
	c.updateStatsMetrics(kafka.ReaderStats{Lag: 42})
	require.Equal(t, float64(42), gaugeMetricValue(t, metrics.KafkaConsumerLagMessages))

	c.lagSource = stubLagSource{err: errors.New("kafka unavailable")}
	before := counterValue(t, metrics.KafkaPartitionLagErrorsTotal)
	c.reportPartitionLag(context.Background())

	assert.Equal(t, before+1, counterValue(t, metrics.KafkaPartitionLagErrorsTotal))
	assert.Equal(t, float64(42), gaugeMetricValue(t, metrics.KafkaConsumerLagMessages),
		"при ошибке точного lag остаётся оценка Reader.Stats()")
}

func TestComputePartitionLag(t *testing.T) {
	tests := []struct {
		name        string
		hwm         int64
		committed   int64
		startOffset int64
		expected    int64
	}{
		{name: "normal", hwm: 100, committed: 90, startOffset: kafka.LastOffset, expected: 10},
		{name: "caught up", hwm: 100, committed: 100, startOffset: kafka.LastOffset, expected: 0},
		{name: "committed ahead clamped", hwm: 100, committed: 120, startOffset: kafka.LastOffset, expected: 0},
		{name: "uncommitted first offset", hwm: 100, committed: -1, startOffset: kafka.FirstOffset, expected: 100},
		{name: "uncommitted last offset", hwm: 100, committed: -1, startOffset: kafka.LastOffset, expected: 0},
		{name: "empty topic first offset", hwm: 0, committed: -1, startOffset: kafka.FirstOffset, expected: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, computePartitionLag(tt.hwm, tt.committed, tt.startOffset))
		})
	}
}
