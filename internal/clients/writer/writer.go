package writer

import (
	"context"
	"fmt"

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

func (w *ProducerKafka) Close() {
	w.writer.Close()
}
