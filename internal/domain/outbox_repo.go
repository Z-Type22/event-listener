package domain

import (
	"context"
	"listener/internal/domain/models"
)

type OutboxRepository interface {
	CreateEvent(ctx context.Context, event *models.OutboxEvent) error
}
