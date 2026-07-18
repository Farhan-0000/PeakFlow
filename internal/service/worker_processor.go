package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"peakflow/internal/domain"
	"peakflow/internal/repository"
)

const MaxRetries = 3

var (
	ErrSimulatedTransient     = errors.New("simulated transient failure")
	ErrSimulatedFatal         = errors.New("simulated fatal DLQ failure")
	ErrOrderStuckInProcessing = errors.New("order is stuck in PROCESSING state")
)

type EventPublisher interface {
	Publish(ctx context.Context, topic string, key []byte, value []byte) error
}

type WorkerProcessor struct {
	orderRepo *repository.OrderRepository
	publisher EventPublisher
}

func NewWorkerProcessor(orderRepo *repository.OrderRepository, publisher EventPublisher) *WorkerProcessor {
	return &WorkerProcessor{
		orderRepo: orderRepo,
		publisher: publisher,
	}
}

func (w *WorkerProcessor) ProcessRecord(ctx context.Context, record *kgo.Record) error {
	var payload domain.OrderCreatedPayload
	if err := json.Unmarshal(record.Value, &payload); err != nil {
		slog.Error("Failed to unmarshal order created payload", "error", err)
		return err // Unrecoverable parsing error, we have to return error (which prevents commit in this design, though arguably unparseable should go to DLQ. For MVP, we return error)
	}

	slog.Info("Worker received event", "topic", record.Topic, "order_id", payload.OrderID, "event_id", payload.EventID, "attempt", payload.Attempt)

	err := w.ProcessOrder(ctx, payload.OrderID, payload.Attempt)
	if err != nil {
		slog.Error("Order processing failed", "order_id", payload.OrderID, "error", err)
		return w.handleFailure(ctx, payload, err)
	}

	slog.Info("Order successfully processed", "order_id", payload.OrderID)
	return nil
}

func (w *WorkerProcessor) ProcessOrder(ctx context.Context, orderID uuid.UUID, attempt int) error {
	order, err := w.orderRepo.GetByID(ctx, orderID)
	if err != nil {
		return fmt.Errorf("failed to fetch order: %w", err)
	}

	// 1. PENDING -> PROCESSING
	updated, err := w.orderRepo.UpdateOrderStatus(ctx, orderID, domain.OrderStatusPending, domain.OrderStatusProcessing)
	if err != nil {
		return fmt.Errorf("failed to update status to PROCESSING: %w", err)
	}
	if !updated {
		// Transition failed. Distinguish the state carefully.
		currentOrder, fetchErr := w.orderRepo.GetByID(ctx, orderID)
		if fetchErr != nil {
			return fmt.Errorf("failed to fetch order to check status: %w", fetchErr)
		}

		if currentOrder.Status == domain.OrderStatusProcessed {
			slog.Info("Order already PROCESSED, safely skipping duplicate", "order_id", orderID)
			return nil // Safe success
		}
		if currentOrder.Status == domain.OrderStatusFailed {
			slog.Info("Order already FAILED, safely skipping duplicate", "order_id", orderID)
			return nil // Safe success
		}
		if currentOrder.Status == domain.OrderStatusProcessing {
			// This state is ambiguous. Another consumer is processing it, or a worker crashed.
			// Attempt to reclaim if the previous processing attempt has gone stale.
			reclaimed, reclaimErr := w.orderRepo.ReclaimStaleProcessing(ctx, orderID, 30*time.Second)
			if reclaimErr != nil {
				return fmt.Errorf("failed to attempt reclaim of stale order: %w", reclaimErr)
			}

			if reclaimed {
				slog.Info("Successfully reclaimed stale PROCESSING order", "order_id", orderID)
				// Since we reclaimed it, we now own the processing attempt. We can proceed.
			} else {
				// Not stale enough yet, another worker might still be alive and processing it.
				// Returning an error prevents offset commit, allowing it to be redelivered later.
				slog.Info("Order is actively PROCESSING (not stale), skipping to avoid concurrent execution", "order_id", orderID)
				return ErrOrderStuckInProcessing
			}
		}
	}

	// Failure simulation
	for _, item := range order.Items {
		// Transient Failure Product
		if item.ProductID.String() == "00000000-0000-0000-0000-000000000002" {
			if attempt < 2 {
				return ErrSimulatedTransient
			}
		}
		// DLQ Fatal Failure Product
		if item.ProductID.String() == "00000000-0000-0000-0000-000000000003" {
			return ErrSimulatedFatal
		}
	}

	// Simulate work
	time.Sleep(500 * time.Millisecond)

	// 2. PROCESSING -> PROCESSED
	updated, err = w.orderRepo.UpdateOrderStatus(ctx, orderID, domain.OrderStatusProcessing, domain.OrderStatusProcessed)
	if err != nil {
		return fmt.Errorf("failed to update status to PROCESSED: %w", err)
	}

	return nil
}

func (w *WorkerProcessor) handleFailure(ctx context.Context, payload domain.OrderCreatedPayload, err error) error {
	if errors.Is(err, ErrOrderStuckInProcessing) {
		// Do not route to retry/dlq. Just return the error so the offset is not committed and it gets redelivered.
		// In a production system, this would cause a spin loop and should be handled via a delayed retry topic,
		// but for this MVP, we explicitly want to leave it uncommitted without burning retry attempts.
		return err
	}

	// If fatal DLQ simulated, jump straight to DLQ by maxing attempts
	if errors.Is(err, ErrSimulatedFatal) {
		payload.Attempt = MaxRetries
	}

	payload.Attempt++
	payload.ErrorMessage = err.Error()
	now := time.Now().UTC()
	payload.FailedAt = &now

	var topic string
	if payload.Attempt > MaxRetries {
		topic = "orders.dlq"
		slog.Warn("Max retries exceeded, routing to DLQ", "order_id", payload.OrderID)
		// Mark order as FAILED
		_, dbErr := w.orderRepo.UpdateOrderStatus(ctx, payload.OrderID, domain.OrderStatusProcessing, domain.OrderStatusFailed)
		if dbErr != nil {
			slog.Error("Failed to update order status to FAILED", "order_id", payload.OrderID, "error", dbErr)
			return fmt.Errorf("failed to update order status to FAILED: %w", dbErr)
		}
	} else {
		topic = "orders.retry"
		slog.Info("Transient failure, routing to retry", "order_id", payload.OrderID, "attempt", payload.Attempt)
	}

	newPayloadBytes, marshalErr := json.Marshal(payload)
	if marshalErr != nil {
		slog.Error("Failed to marshal retry/dlq payload", "error", marshalErr)
		return marshalErr
	}

	produceErr := w.publisher.Publish(ctx, topic, []byte(payload.OrderID.String()), newPayloadBytes)
	if produceErr != nil {
		slog.Error("Failed to publish to retry/dlq topic", "topic", topic, "error", produceErr)
		return produceErr
	}

	return nil
}
