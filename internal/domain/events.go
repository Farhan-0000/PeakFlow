package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type OutboxEvent struct {
	ID            uuid.UUID       `json:"id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   uuid.UUID       `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Payload       json.RawMessage `json:"payload"`
	PublishedAt   *time.Time      `json:"published_at"`
	CreatedAt     time.Time       `json:"created_at"`
}

type OrderCreatedPayload struct {
	EventID      uuid.UUID  `json:"event_id"`
	EventType    string     `json:"event_type"`
	Version      int        `json:"version"`
	OccurredAt   time.Time  `json:"occurred_at"`
	OrderID      uuid.UUID  `json:"order_id"`
	Attempt      int        `json:"attempt"`       // For Retry tracking
	ErrorMessage string     `json:"error_message"` // For DLQ payload
	FailedAt     *time.Time `json:"failed_at"`     // For DLQ payload
}
