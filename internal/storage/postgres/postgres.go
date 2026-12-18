package postgres

import (
	"context"
	"fmt"
	"log/slog"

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
	const query = `
		INSERT INTO outbox_events (id, event_type, aggregate, payload, created_at)
		VALUES ($1, $2, $3, $4, $5)
	`

	_, err := s.db.Exec(
		ctx, query, event.ID, event.EventType, event.Aggregate, event.Payload, event.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}

	return nil
}
