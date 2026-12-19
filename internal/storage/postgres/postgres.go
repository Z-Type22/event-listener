package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"sort"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"listener/internal/config"
	"listener/internal/domain/models"
)

type Storage struct {
	db  *pgxpool.Pool
	log *slog.Logger
}

func New(log *slog.Logger, cfg config.Database) *Storage {
	dsn := fmt.Sprintf(
		"postgres://%s:%s@%s:%d/%s?sslmode=%s",
		cfg.User,
		cfg.Password,
		cfg.Host,
		cfg.Port,
		cfg.Name,
		cfg.SSLMode,
	)

	db, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		panic(fmt.Errorf("open database: %w", err))
	}

	if err := db.Ping(context.Background()); err != nil {
		db.Close()
		panic(fmt.Errorf("ping database: %w", err))
	}

	return &Storage{
		log: log,
		db:  db,
	}
}

func (s *Storage) Close() {
	s.db.Close()
	s.log.Info("storage closed")
}

func (s *Storage) CreateEvent(ctx context.Context, event *models.OutboxEvent) error {
	const op = "storage.postgres.CreateEvent"

	const query = `
		INSERT INTO outbox_events (id, event_type, aggregate, payload, created_at)
		VALUES ($1, $2, $3, $4, $5)
	`

	log := s.log.With(slog.String("op", op))

	_, err := s.db.Exec(
		ctx, query, event.ID, event.EventType, event.Aggregate, event.Payload, event.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}

	log.Info("outbox event created", slog.String("event_type", event.EventType))

	return nil
}

func (s *Storage) GetEvents(ctx context.Context, batchSize int) ([]models.OutboxEvent, error) {
	const op = "storage.postgres.GetEvents"

	const query = `
		WITH picked AS (
			SELECT id
			FROM outbox_events
			WHERE published_at IS NULL AND pending = FALSE
			ORDER BY created_at ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_events e
		SET pending = TRUE
		FROM picked
		WHERE e.id = picked.id
		RETURNING e.id, e.event_type, e.aggregate, e.last_error, e.attempts, 
			e.pending, e.payload, e.created_at, e.published_at
	`

	log := s.log.With(slog.String("op", op))

	rows, err := s.db.Query(ctx, query, batchSize)
	if err != nil {
		return nil, fmt.Errorf("get events: %w", err)
	}

	events, err := pgx.CollectRows(rows, pgx.RowToStructByName[models.OutboxEvent])
	if err != nil {
		return nil, fmt.Errorf("scan events: %w", err)
	}

	sort.Slice(events, func(i, j int) bool {
		return events[i].CreatedAt.Before(events[j].CreatedAt)
	})

	log.Info("events have been received", slog.Int("count", len(events)), slog.Int("batch_size", batchSize))

	return events, nil
}

func (s *Storage) MarkPublished(ctx context.Context, id uuid.UUID) error {
	const op = "storage.postgres.MarkFailed"

	const query = `
		UPDATE outbox_events SET published_at = now(), pending = FALSE
		WHERE id = $1 AND published_at IS NULL
	`

	log := s.log.With(slog.String("op", op))

	if _, err := s.db.Exec(ctx, query, id); err != nil {
		return fmt.Errorf("mark event as published: %w", err)
	}

	log.Info("event marked as published")

	return nil
}

func (s *Storage) MarkFailed(ctx context.Context, id uuid.UUID, updateErr error) error {
	const op = "storage.postgres.MarkFailed"

	log := s.log.With(slog.String("op", op))

	const query = `
		UPDATE outbox_events SET attempts = attempts + 1, last_error = $2, pending = FALSE
		WHERE id = $1`

	if _, err := s.db.Exec(ctx, query, id, updateErr.Error()); err != nil {
		return fmt.Errorf("mark event as failed: %w", err)
	}

	log.Info("event marked as failed", slog.String("last_error", updateErr.Error()))

	return nil
}
