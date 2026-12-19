package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/segmentio/kafka-go"
)

const dlqPublishTimeout = 5 * time.Second

// DeadLetter — обёртка poison-сообщения, публикуемая в DLQ.
// Payload хранится как []byte и кодируется encoding/json в base64,
// поэтому исходные байты (включая невалидный UTF-8/JSON) не теряются.
type DeadLetter struct {
	Reason          string    `json:"reason"`
	Error           string    `json:"error,omitempty"`
	SourceTopic     string    `json:"source_topic,omitempty"`
	SourcePartition int       `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
	FailedAt        time.Time `json:"failed_at"`
	Payload         []byte    `json:"payload"`
}

// DeadLetterPublisher отправляет poison-сообщения в DLQ.
type DeadLetterPublisher interface {
	Publish(ctx context.Context, record DeadLetter) error
}

// dlqMessageWriter — минимальный интерфейс kafka.Writer для тестируемости.
type dlqMessageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

// KafkaDLQPublisher публикует DeadLetter в Kafka-топик DLQ.
type KafkaDLQPublisher struct {
	writer dlqMessageWriter
	closer io.Closer
}

// NewKafkaDLQPublisher создает publisher для DLQ-топика.
func NewKafkaDLQPublisher(brokers []string, topic string) *KafkaDLQPublisher {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond,
		BatchSize:    1,
		RequiredAcks: kafka.RequireOne,
	}
	return &KafkaDLQPublisher{writer: writer, closer: writer}
}

// newKafkaDLQPublisherWithWriter создает publisher с подменённым writer'ом для тестов.
func newKafkaDLQPublisherWithWriter(writer dlqMessageWriter) *KafkaDLQPublisher {
	p := &KafkaDLQPublisher{writer: writer}
	if closer, ok := writer.(io.Closer); ok {
		p.closer = closer
	}
	return p
}

// Publish сериализует DeadLetter и отправляет его в DLQ.
func (p *KafkaDLQPublisher) Publish(ctx context.Context, record DeadLetter) error {
	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("сериализация DLQ-записи: %w", err)
	}

	publishCtx, cancel := context.WithTimeout(ctx, dlqPublishTimeout)
	defer cancel()

	if err := p.writer.WriteMessages(publishCtx, kafka.Message{
		Key:   []byte(record.Reason),
		Value: data,
	}); err != nil {
		return fmt.Errorf("отправка в DLQ: %w", err)
	}
	return nil
}

// Close закрывает Kafka writer DLQ, если он есть.
func (p *KafkaDLQPublisher) Close() error {
	if p.closer == nil {
		return nil
	}
	return p.closer.Close()
}
