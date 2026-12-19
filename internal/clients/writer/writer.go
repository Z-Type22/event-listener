package writer

import (
	"context"
	"encoding/json"
	"fmt"
	"listener/internal/domain/models"

	"github.com/segmentio/kafka-go"
)

type ProducerKafka struct {
	writer  *kafka.Writer
	brokers []string
}

func New(brokers []string, topic string) *ProducerKafka {
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: brokers,
		Topic:   topic,
	})

	return &ProducerKafka{
		writer:  writer,
		brokers: brokers,
	}
}

func (w *ProducerKafka) Publish(ctx context.Context, data []byte) error {
	msg := kafka.Message{Value: data}

	if err := w.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("write kafka message: %w", err)
	}

	return nil
}

func (w *ProducerKafka) Send(ctx context.Context, event *models.OutboxEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal outbox event: %w", err)
	}

	msg := kafka.Message{Value: payload}

	if err := w.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("write kafka message: %w", err)
	}

	return nil
}

func (w *ProducerKafka) Close() {
	w.writer.Close()
}
