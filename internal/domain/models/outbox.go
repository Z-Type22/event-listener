package models

import (
	"time"

	"github.com/google/uuid"
)

type OutboxEvent struct {
	ID          uuid.UUID  `gorm:"type:uuid;primaryKey" json:"id"`
	EventType   string     `gorm:"column:event_type" json:"event_type"`
	Aggregate   string     `gorm:"column:aggregate" json:"aggregate"`
	LastError   string     `gorm:"column:last_error" json:"last_error"`
	Attempts    int        `gorm:"column:attempts;default:0" json:"attempts"`
	Pending     bool       `gorm:"column:pending;default:false" json:"-"`
	Payload     []byte     `gorm:"column:payload" json:"payload"`
	CreatedAt   time.Time  `gorm:"column:created_at" json:"created_at"`
	PublishedAt *time.Time `gorm:"column:published_at" json:"published_at"`
}
