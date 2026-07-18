package domain

import (
	"time"

	"github.com/google/uuid"
)

const (
	OrderStatusPending    = "PENDING"
	OrderStatusProcessing = "PROCESSING"
	OrderStatusProcessed  = "PROCESSED"
	OrderStatusFailed     = "FAILED"
)

type Order struct {
	ID             uuid.UUID   `json:"id"`
	IdempotencyKey string      `json:"idempotency_key,omitempty"`
	Status         string      `json:"status"`
	TotalAmount    int         `json:"total_amount"`
	Items          []OrderItem `json:"items,omitempty"`
	CreatedAt      time.Time   `json:"created_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
}

type OrderItem struct {
	OrderID   uuid.UUID `json:"order_id,omitempty"`
	ProductID uuid.UUID `json:"product_id"`
	Quantity  int       `json:"quantity"`
	UnitPrice int       `json:"unit_price"`
}
