package consumer

import (
	"context"
	"fmt"
	"net"
	"sort"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

// lagQueryTimeout ограничивает время запроса committed/high-watermark offset,
// чтобы периодический сбор lag не блокировал отчётность по метрикам.
const lagQueryTimeout = 3 * time.Second

// PartitionLag — точное состояние одной партиции топика для consumer group.
type PartitionLag struct {
	Topic           string
	Partition       int
	HighWatermark   int64
	CommittedOffset int64
	Lag             int64
}

// LagSource возвращает точный lag по партициям топика.
// Реализация по умолчанию — KafkaLagSource (kafka-go Client).
type LagSource interface {
	PartitionLag(ctx context.Context) ([]PartitionLag, error)
}

// lagClient — минимальный срез kafka.Client для unit-тестирования.
type lagClient interface {
	Metadata(ctx context.Context, req *kafka.MetadataRequest) (*kafka.MetadataResponse, error)
	ListOffsets(ctx context.Context, req *kafka.ListOffsetsRequest) (*kafka.ListOffsetsResponse, error)
	OffsetFetch(ctx context.Context, req *kafka.OffsetFetchRequest) (*kafka.OffsetFetchResponse, error)
}

// KafkaLagSource вычисляет точный per-partition lag как
// high watermark (ListOffsets LastOffset) минус committed offset группы
// (OffsetFetch). Для партиций без committed offset поведение зависит от
// startOffset: при чтении с начала lag равен high watermark, при чтении
// только новых сообщений — нулю.
type KafkaLagSource struct {
	client      lagClient
	addr        net.Addr
	topic       string
	groupID     string
	startOffset int64
}

// NewKafkaLagSource создаёт источник точного lag через kafka-go Client.
func NewKafkaLagSource(brokers []string, topic, groupID string, startOffset int64) *KafkaLagSource {
	addr := kafka.TCP(brokers...)
	return &KafkaLagSource{
		client: &kafka.Client{
			Addr:    addr,
			Timeout: lagQueryTimeout,
		},
		addr:        addr,
		topic:       topic,
		groupID:     groupID,
		startOffset: startOffset,
	}
}

func newKafkaLagSourceWithClient(client lagClient, addr net.Addr, topic, groupID string, startOffset int64) *KafkaLagSource {
	return &KafkaLagSource{
		client:      client,
		addr:        addr,
		topic:       topic,
		groupID:     groupID,
		startOffset: startOffset,
	}
}

// PartitionLag запрашивает метаданные топика, high watermark и committed offset
// группы и возвращает lag по каждой партиции, отсортированный по номеру.
func (s *KafkaLagSource) PartitionLag(ctx context.Context) ([]PartitionLag, error) {
	metaCtx, cancel := context.WithTimeout(ctx, lagQueryTimeout)
	meta, err := s.client.Metadata(metaCtx, &kafka.MetadataRequest{
		Addr:   s.addr,
		Topics: []string{s.topic},
	})
	cancel()
	if err != nil {
		return nil, fmt.Errorf("metadata %s: %w", s.topic, err)
	}

	partitions := s.topicPartitions(meta)
	if len(partitions) == 0 {
		return nil, fmt.Errorf("metadata %s: no partitions found", s.topic)
	}

	listCtx, cancelList := context.WithTimeout(ctx, lagQueryTimeout)
	listResp, err := s.client.ListOffsets(listCtx, &kafka.ListOffsetsRequest{
		Addr: s.addr,
		Topics: map[string][]kafka.OffsetRequest{
			s.topic: offsetRequests(partitions),
		},
	})
	cancelList()
	if err != nil {
		return nil, fmt.Errorf("list offsets %s: %w", s.topic, err)
	}

	fetchCtx, cancelFetch := context.WithTimeout(ctx, lagQueryTimeout)
	fetchResp, err := s.client.OffsetFetch(fetchCtx, &kafka.OffsetFetchRequest{
		Addr:    s.addr,
		GroupID: s.groupID,
		Topics: map[string][]int{
			s.topic: partitions,
		},
	})
	cancelFetch()
	if err != nil {
		return nil, fmt.Errorf("offset fetch group %s: %w", s.groupID, err)
	}
	if fetchResp.Error != nil {
		return nil, fmt.Errorf("offset fetch group %s: %w", s.groupID, fetchResp.Error)
	}

	highWatermarks := make(map[int]int64, len(partitions))
	for _, po := range listResp.Topics[s.topic] {
		if po.Error != nil {
			return nil, fmt.Errorf("list offsets %s[%d]: %w", s.topic, po.Partition, po.Error)
		}
		highWatermarks[po.Partition] = po.LastOffset
	}

	committed := make(map[int]int64, len(partitions))
	for _, po := range fetchResp.Topics[s.topic] {
		if po.Error != nil {
			return nil, fmt.Errorf("offset fetch %s[%d]: %w", s.topic, po.Partition, po.Error)
		}
		committed[po.Partition] = po.CommittedOffset
	}

	result := make([]PartitionLag, 0, len(partitions))
	for _, partition := range partitions {
		hwm, ok := highWatermarks[partition]
		if !ok || hwm < 0 {
			continue
		}
		committedOffset := committed[partition]
		lag := computePartitionLag(hwm, committedOffset, s.startOffset)
		result = append(result, PartitionLag{
			Topic:           s.topic,
			Partition:       partition,
			HighWatermark:   hwm,
			CommittedOffset: committedOffset,
			Lag:             lag,
		})
	}
	return result, nil
}

func computePartitionLag(highWatermark, committedOffset, startOffset int64) int64 {
	if committedOffset >= 0 {
		lag := highWatermark - committedOffset
		if lag < 0 {
			return 0
		}
		return lag
	}
	// Группа ещё не коммитила offset. Для FirstOffset читаем весь топик,
	// для LastOffset — только новые сообщения.
	if startOffset == kafka.FirstOffset {
		if highWatermark < 0 {
			return 0
		}
		return highWatermark
	}
	return 0
}

func (s *KafkaLagSource) topicPartitions(meta *kafka.MetadataResponse) []int {
	for _, topic := range meta.Topics {
		if topic.Name != s.topic {
			continue
		}
		partitions := make([]int, 0, len(topic.Partitions))
		for _, p := range topic.Partitions {
			partitions = append(partitions, p.ID)
		}
		sort.Ints(partitions)
		return partitions
	}
	return nil
}

func offsetRequests(partitions []int) []kafka.OffsetRequest {
	requests := make([]kafka.OffsetRequest, 0, len(partitions))
	for _, partition := range partitions {
		requests = append(requests, kafka.LastOffsetOf(partition))
	}
	return requests
}

// reportPartitionLag обновляет точные per-partition метрики. При ошибке
// сохраняются значения из Reader.Stats(), а ошибка учитывается счётчиком.
func (c *KafkaConsumer) reportPartitionLag(ctx context.Context) {
	if c.lagSource == nil {
		return
	}
	queryCtx, cancel := context.WithTimeout(ctx, lagQueryTimeout)
	defer cancel()
	lags, err := c.lagSource.PartitionLag(queryCtx)
	if err != nil {
		metrics.KafkaPartitionLagErrorsTotal.Inc()
		return
	}
	var total int64
	for _, p := range lags {
		partition := fmt.Sprintf("%d", p.Partition)
		metrics.KafkaPartitionLagMessages.WithLabelValues(p.Topic, partition).Set(float64(p.Lag))
		metrics.KafkaPartitionHighWatermark.WithLabelValues(p.Topic, partition).Set(float64(p.HighWatermark))
		metrics.KafkaPartitionCommittedOffset.WithLabelValues(p.Topic, partition).Set(float64(p.CommittedOffset))
		total += p.Lag
	}
	metrics.KafkaConsumerLagMessages.Set(float64(total))
}
