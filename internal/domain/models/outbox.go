package models

import (
	"time"

	"github.com/google/uuid"
)

type OutboxEvent struct {
	ID          uuid.UUID  `json:"id"`
	EventType   string     `json:"event_type"`
	Aggregate   string     `json:"aggregate"`
	LastError   string     `json:"last_error"`
	Attempts    int        `json:"attempts"`
	Pending     bool       `json:"-"`
	Payload     []byte     `json:"payload"`
	CreatedAt   time.Time  `json:"created_at"`
	PublishedAt *time.Time `json:"published_at"`
}
