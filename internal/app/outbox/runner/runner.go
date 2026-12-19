package runner

import (
	"context"
	"fmt"
	"listener/internal/domain/models"
	"listener/internal/lib/backoff"
	"listener/internal/lib/logger/sl"
	"log/slog"
	"time"

	"github.com/google/uuid"
)

type Storage interface {
	GetEvents(ctx context.Context, batchSize int) ([]models.OutboxEvent, error)
	MarkPublished(ctx context.Context, eventID uuid.UUID) error
	MarkFailed(ctx context.Context, eventID uuid.UUID, err error) error
}

type Producer interface {
	Send(ctx context.Context, event *models.OutboxEvent) error
}

type OutboxRunner struct {
	log          *slog.Logger
	storage      Storage
	producer     Producer
	batchSize    int
	maxRetries   int
	pollInterval time.Duration
	backoff      *backoff.Backoff
}

func New(
	log *slog.Logger,
	storage Storage,
	producer Producer,
	batchSize int,
	maxRetries int,
	pollInterval time.Duration,
	baseDelay time.Duration,
	maxDelay time.Duration,
) *OutboxRunner {
	backoff := backoff.New(baseDelay, maxDelay)

	return &OutboxRunner{
		log:          log,
		storage:      storage,
		producer:     producer,
		batchSize:    batchSize,
		maxRetries:   maxRetries,
		pollInterval: pollInterval,
		backoff:      backoff,
	}
}

func (o *OutboxRunner) Run(ctx context.Context) error {
	o.log.Info("starting outbox runner")

	ticker := time.NewTicker(o.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			o.log.Info("outbox runner stopped")
			return nil
		case <-ticker.C:
			// WithoutCancel is needed so that the parent ctx doesn’t context for the batch.
			batchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			err := o.processBatch(batchCtx)
			cancel()

			if err != nil {
				o.log.Error("failed to process outbox batch", sl.Err(err))
			}
		}
	}
}

func (o *OutboxRunner) processBatch(ctx context.Context) error {
	events, err := o.storage.GetEvents(ctx, o.batchSize)
	if err != nil {
		return fmt.Errorf("get outbox events: %w", err)
	}

	for i := range events {
		event := &events[i]

		if err := o.processEvent(ctx, event); err != nil {
			o.log.Error(
				"failed to process outbox event",
				slog.String("event_id", event.ID.String()),
				slog.String("event_type", event.EventType),
				sl.Err(err),
			)

			continue
		}

		o.log.Info(
			"outbox event sent",
			slog.String("event_id", event.ID.String()),
			slog.String("event_type", event.EventType),
		)
	}

	return nil
}

func (o *OutboxRunner) processEvent(ctx context.Context, event *models.OutboxEvent) error {
	for attempt := 0; attempt <= o.maxRetries; attempt++ {
		if attempt > 0 {
			delay := o.backoff.GetBackoff(attempt)

			o.log.Info(
				"retrying outbox event",
				slog.String("event_id", event.ID.String()),
				slog.Int("attempt", attempt),
				slog.Int("max_retries", o.maxRetries),
				slog.String("delay", delay.String()),
			)

			if err := o.backoff.Sleep(ctx, delay); err != nil {
				return fmt.Errorf("wait before retry: %w", err)
			}
		}

		err := o.producer.Send(ctx, event)
		if err == nil {
			if err := o.storage.MarkPublished(ctx, event.ID); err != nil {
				return fmt.Errorf("mark event as published: %w", err)
			}

			return nil
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if attempt == o.maxRetries {
			if markErr := o.storage.MarkFailed(ctx, event.ID, err); markErr != nil {
				o.log.Error(
					"failed to mark outbox event as failed",
					slog.String("event_id", event.ID.String()),
					sl.Err(markErr),
				)
			}

			return fmt.Errorf("send event after %d attempts: %w", attempt+1, err)
		}

		o.log.Error(
			"failed to send outbox event, retrying",
			slog.String("event_id", event.ID.String()),
			slog.Int("attempt", attempt+1),
			sl.Err(err),
		)
	}

	return nil
}
