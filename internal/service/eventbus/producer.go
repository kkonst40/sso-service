package eventbus

import (
	"context"
	"fmt"
	"time"

	"github.com/kkonst40/sso-service/internal/config"
	"github.com/kkonst40/sso-service/internal/domain/event"
	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
}

func NewProducer(cfg *config.Config) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(fmt.Sprintf("%s:%s", cfg.Kafka.Host, cfg.Kafka.Port)),
			Topic:        event.TopicUserEvents,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
			BatchTimeout: 10 * time.Millisecond,
			WriteTimeout: 5 * time.Second,
			ReadTimeout:  5 * time.Second,
		},
	}
}

// Publish sends one already validated event to Kafka. Messages with the same
// key go to the same partition, preserving per-aggregate ordering.
func (p *Producer) Publish(ctx context.Context, key string, value []byte) error {
	if key == "" {
		return fmt.Errorf("publish event: message key is empty")
	}
	if len(value) == 0 {
		return fmt.Errorf("publish event: message value is empty")
	}

	if err := p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: value,
	}); err != nil {
		return fmt.Errorf("write message with key %q: %w", key, err)
	}

	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
