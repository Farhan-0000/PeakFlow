package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"peakflow/internal/domain"
)

type OrderRepository struct {
	db *pgxpool.Pool
}

func NewOrderRepository(db *pgxpool.Pool) *OrderRepository {
	return &OrderRepository{db: db}
}

func (r *OrderRepository) GetByIdempotencyKey(ctx context.Context, key string) (*domain.Order, error) {
	queryOrder := `
		SELECT id, idempotency_key, status, total_amount, created_at, updated_at
		FROM orders
		WHERE idempotency_key = $1
	`

	var o domain.Order
	err := r.db.QueryRow(ctx, queryOrder, key).Scan(
		&o.ID,
		&o.IdempotencyKey,
		&o.Status,
		&o.TotalAmount,
		&o.CreatedAt,
		&o.UpdatedAt,
	)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	// Fetch items
	queryItems := `
		SELECT product_id, quantity, unit_price
		FROM order_items
		WHERE order_id = $1
	`

	rows, err := r.db.Query(ctx, queryItems, o.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var item domain.OrderItem
		if err := rows.Scan(&item.ProductID, &item.Quantity, &item.UnitPrice); err != nil {
			return nil, err
		}
		item.OrderID = o.ID
		o.Items = append(o.Items, item)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return &o, nil
}

func (r *OrderRepository) GetByID(ctx context.Context, id uuid.UUID) (*domain.Order, error) {
	queryOrder := `
		SELECT id, idempotency_key, status, total_amount, created_at, updated_at
		FROM orders
		WHERE id = $1
	`

	var o domain.Order
	err := r.db.QueryRow(ctx, queryOrder, id).Scan(
		&o.ID,
		&o.IdempotencyKey,
		&o.Status,
		&o.TotalAmount,
		&o.CreatedAt,
		&o.UpdatedAt,
	)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	// Fetch items
	queryItems := `
		SELECT product_id, quantity, unit_price
		FROM order_items
		WHERE order_id = $1
	`

	rows, err := r.db.Query(ctx, queryItems, o.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var item domain.OrderItem
		if err := rows.Scan(&item.ProductID, &item.Quantity, &item.UnitPrice); err != nil {
			return nil, err
		}
		item.OrderID = o.ID
		o.Items = append(o.Items, item)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return &o, nil
}

func (r *OrderRepository) CreateOrder(ctx context.Context, order *domain.Order) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	insertOrderQuery := `
		INSERT INTO orders (status, total_amount, idempotency_key)
		VALUES ($1, $2, $3)
		RETURNING id, created_at, updated_at
	`
	err = tx.QueryRow(ctx, insertOrderQuery, order.Status, order.TotalAmount, order.IdempotencyKey).Scan(&order.ID, &order.CreatedAt, &order.UpdatedAt)
	if err != nil {
		return err // Let caller check for unique constraint violation (code 23505)
	}

	insertItemQuery := `
		INSERT INTO order_items (order_id, product_id, quantity, unit_price)
		VALUES ($1, $2, $3, $4)
	`

	for i := range order.Items {
		item := &order.Items[i]
		item.OrderID = order.ID
		_, err := tx.Exec(ctx, insertItemQuery, item.OrderID, item.ProductID, item.Quantity, item.UnitPrice)
		if err != nil {
			return err
		}
	}

	// Phase 4: Create outbox event
	eventID := uuid.New()
	eventPayload := domain.OrderCreatedPayload{
		EventID:    eventID,
		EventType:  "order.created",
		Version:    1,
		OccurredAt: time.Now().UTC(),
		OrderID:    order.ID,
	}

	payloadJSON, err := json.Marshal(eventPayload)
	if err != nil {
		return fmt.Errorf("failed to marshal outbox event: %w", err)
	}

	insertOutboxQuery := `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, $2, $3, $4, $5)
	`
	_, err = tx.Exec(ctx, insertOutboxQuery, eventID, "order", order.ID, "order.created", payloadJSON)
	if err != nil {
		return fmt.Errorf("failed to insert outbox event: %w", err)
	}

	return tx.Commit(ctx)
}

func (r *OrderRepository) UpdateOrderStatus(ctx context.Context, orderID uuid.UUID, expectedCurrentStatus, newStatus string) (bool, error) {
	query := `
		UPDATE orders
		SET status = $1, updated_at = NOW()
		WHERE id = $2 AND status = $3
	`
	tag, err := r.db.Exec(ctx, query, newStatus, orderID, expectedCurrentStatus)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (r *OrderRepository) ReclaimStaleProcessing(ctx context.Context, orderID uuid.UUID, timeout time.Duration) (bool, error) {
	// The interval string format in postgres can just use seconds.
	query := `
		UPDATE orders
		SET updated_at = NOW()
		WHERE id = $1 
		  AND status = 'PROCESSING'
		  AND updated_at < NOW() - $2::interval
	`
	intervalStr := fmt.Sprintf("%f seconds", timeout.Seconds())
	tag, err := r.db.Exec(ctx, query, orderID, intervalStr)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}
