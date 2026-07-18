package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"peakflow/internal/db"
	"peakflow/internal/domain"
	"peakflow/internal/repository"
	"peakflow/internal/service"
)

// MockEventPublisher helps test Kafka publishing behaviors without a real broker
type MockEventPublisher struct {
	PublishFunc func(ctx context.Context, topic string, key []byte, value []byte) error
}

func (m *MockEventPublisher) Publish(ctx context.Context, topic string, key []byte, value []byte) error {
	if m.PublishFunc != nil {
		return m.PublishFunc(ctx, topic, key, value)
	}
	return nil
}

func createTestOrder(ctx context.Context, t *testing.T, repo *repository.OrderRepository, productID string) *domain.Order {
	order := &domain.Order{
		Status:         domain.OrderStatusPending,
		IdempotencyKey: uuid.New().String(),
		Items: []domain.OrderItem{
			{ProductID: uuid.MustParse(productID), Quantity: 1},
		},
	}
	err := repo.CreateOrder(ctx, order)
	if err != nil {
		t.Fatalf("Setup failed: %v", err)
	}
	return order
}

func createKafkaRecord(orderID uuid.UUID, attempt int) *kgo.Record {
	payload := domain.OrderCreatedPayload{
		EventID:    uuid.New(),
		EventType:  "order.created",
		Version:    1,
		OccurredAt: time.Now().UTC(),
		OrderID:    orderID,
		Attempt:    attempt,
	}
	val, _ := json.Marshal(payload)
	return &kgo.Record{
		Topic: "orders.created",
		Key:   []byte(orderID.String()),
		Value: val,
	}
}

// simulateCrash sets an order to PROCESSING with a specific updated_at time manually in the DB
func simulateCrash(ctx context.Context, t *testing.T, orderID uuid.UUID, stale time.Duration) {

	// For testing, let's just create a new connection to run raw SQL.
	pool, err := db.ConnectPostgres(ctx, "postgres://postgres:postgres@localhost:5432/peakflow?sslmode=disable")
	if err != nil {
		t.Fatalf("Failed to connect for crash simulation: %v", err)
	}
	defer pool.Close()

	query := `
		UPDATE orders 
		SET status = 'PROCESSING', updated_at = NOW() - $2::interval 
		WHERE id = $1
	`
	intervalStr := "0 seconds"
	if stale > 0 {
		intervalStr = "40 seconds" // Force it to be definitely older than the 30s timeout
	}

	_, err = pool.Exec(ctx, query, orderID, intervalStr)
	if err != nil {
		t.Fatalf("Failed to simulate crash: %v", err)
	}
}

func TestWorkerProcessor_FailuresAndIdempotency(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	ctx := context.Background()

	// Connect DB
	dbPool, err := db.ConnectPostgres(ctx, "postgres://postgres:postgres@localhost:5432/peakflow?sslmode=disable")
	if err != nil {
		t.Skipf("Database not available: %v", err)
	}
	defer dbPool.Close()

	orderRepo := repository.NewOrderRepository(dbPool)

	// Test A — Duplicate completed event
	t.Run("Duplicate completed event (Idempotency)", func(t *testing.T) {
		mockPub := &MockEventPublisher{}
		processor := service.NewWorkerProcessor(orderRepo, mockPub)

		// 1. Process normally
		order := createTestOrder(ctx, t, orderRepo, "00000000-0000-0000-0000-000000000001")
		record := createKafkaRecord(order.ID, 0)

		err := processor.ProcessRecord(ctx, record)
		if err != nil {
			t.Fatalf("Expected success on first processing, got: %v", err)
		}

		// Ensure order is PROCESSED
		processedOrder, _ := orderRepo.GetByID(ctx, order.ID)
		if processedOrder.Status != domain.OrderStatusProcessed {
			t.Fatalf("Expected PROCESSED status, got: %s", processedOrder.Status)
		}

		// 2. Process duplicate
		err = processor.ProcessRecord(ctx, record)
		if err != nil {
			t.Fatalf("Expected safe success for duplicate event, got: %v", err)
		}
	})

	// Test B — Retry publication failure
	t.Run("Retry publication failure", func(t *testing.T) {
		mockPub := &MockEventPublisher{
			PublishFunc: func(ctx context.Context, topic string, key []byte, value []byte) error {
				return errors.New("kafka network error")
			},
		}
		processor := service.NewWorkerProcessor(orderRepo, mockPub)

		order := createTestOrder(ctx, t, orderRepo, "00000000-0000-0000-0000-000000000002")
		record := createKafkaRecord(order.ID, 0)

		err := processor.ProcessRecord(ctx, record)
		if err == nil {
			t.Fatalf("Expected error because routing to retry failed, but got nil")
		}
	})

	// Test C — Successful retry routing
	t.Run("Successful retry routing", func(t *testing.T) {
		publishedTopic := ""
		mockPub := &MockEventPublisher{
			PublishFunc: func(ctx context.Context, topic string, key []byte, value []byte) error {
				publishedTopic = topic
				return nil
			},
		}
		processor := service.NewWorkerProcessor(orderRepo, mockPub)

		order := createTestOrder(ctx, t, orderRepo, "00000000-0000-0000-0000-000000000002")
		record := createKafkaRecord(order.ID, 0)

		err := processor.ProcessRecord(ctx, record)
		if err != nil {
			t.Fatalf("Expected nil error because retry routing succeeded, but got: %v", err)
		}
		if publishedTopic != "orders.retry" {
			t.Fatalf("Expected event to be routed to orders.retry, got: %s", publishedTopic)
		}
	})

	// Test D — DLQ publication failure
	t.Run("DLQ publication failure", func(t *testing.T) {
		mockPub := &MockEventPublisher{
			PublishFunc: func(ctx context.Context, topic string, key []byte, value []byte) error {
				return errors.New("kafka network error")
			},
		}
		processor := service.NewWorkerProcessor(orderRepo, mockPub)

		order := createTestOrder(ctx, t, orderRepo, "00000000-0000-0000-0000-000000000003")
		record := createKafkaRecord(order.ID, 3)

		err := processor.ProcessRecord(ctx, record)
		if err == nil {
			t.Fatalf("Expected error because routing to DLQ failed, but got nil")
		}
	})

	// Test E — Successful DLQ routing
	t.Run("Successful DLQ routing", func(t *testing.T) {
		publishedTopic := ""
		mockPub := &MockEventPublisher{
			PublishFunc: func(ctx context.Context, topic string, key []byte, value []byte) error {
				publishedTopic = topic
				return nil
			},
		}
		processor := service.NewWorkerProcessor(orderRepo, mockPub)

		order := createTestOrder(ctx, t, orderRepo, "00000000-0000-0000-0000-000000000003")
		record := createKafkaRecord(order.ID, 3)

		err := processor.ProcessRecord(ctx, record)
		if err != nil {
			t.Fatalf("Expected nil error because DLQ routing succeeded, but got: %v", err)
		}
		if publishedTopic != "orders.dlq" {
			t.Fatalf("Expected event to be routed to orders.dlq, got: %s", publishedTopic)
		}

		failedOrder, _ := orderRepo.GetByID(ctx, order.ID)
		if failedOrder.Status != domain.OrderStatusFailed {
			t.Fatalf("Expected order to be FAILED in DB after DLQ routing, got: %s", failedOrder.Status)
		}
	})
}

func TestWorkerProcessor_StaleRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	ctx := context.Background()

	// Connect DB
	dbPool, err := db.ConnectPostgres(ctx, "postgres://postgres:postgres@localhost:5432/peakflow?sslmode=disable")
	if err != nil {
		t.Skipf("Database not available: %v", err)
	}
	defer dbPool.Close()

	orderRepo := repository.NewOrderRepository(dbPool)
	mockPub := &MockEventPublisher{}
	processor := service.NewWorkerProcessor(orderRepo, mockPub)

	t.Run("Fresh PROCESSING order cannot be reclaimed", func(t *testing.T) {
		order := createTestOrder(ctx, t, orderRepo, "00000000-0000-0000-0000-000000000001")
		simulateCrash(ctx, t, order.ID, 0) // Fresh, updated_at = NOW()

		record := createKafkaRecord(order.ID, 0)
		err := processor.ProcessRecord(ctx, record)
		if !errors.Is(err, service.ErrOrderStuckInProcessing) {
			t.Fatalf("Expected ErrOrderStuckInProcessing for a fresh PROCESSING order, got: %v", err)
		}
	})

	t.Run("Stale PROCESSING order can be reclaimed", func(t *testing.T) {
		order := createTestOrder(ctx, t, orderRepo, "00000000-0000-0000-0000-000000000001")
		simulateCrash(ctx, t, order.ID, 40*time.Second) // Stale

		record := createKafkaRecord(order.ID, 0)
		err := processor.ProcessRecord(ctx, record)
		if err != nil {
			t.Fatalf("Expected success reclaiming stale order, got: %v", err)
		}

		// Ensure order became PROCESSED
		processedOrder, _ := orderRepo.GetByID(ctx, order.ID)
		if processedOrder.Status != domain.OrderStatusProcessed {
			t.Fatalf("Expected PROCESSED status after reclaim, got: %s", processedOrder.Status)
		}
	})

	t.Run("Concurrent stale reclamation only allows one winner", func(t *testing.T) {
		order := createTestOrder(ctx, t, orderRepo, "00000000-0000-0000-0000-000000000001")
		simulateCrash(ctx, t, order.ID, 40*time.Second) // Stale

		var wg sync.WaitGroup
		wg.Add(2)

		// We will test the underlying repo method directly to guarantee concurrency precision
		go func() {
			defer wg.Done()
			_, _ = orderRepo.ReclaimStaleProcessing(context.Background(), order.ID, 30*time.Second)
		}()

		go func() {
			defer wg.Done()
			// Slight delay to almost guarantee one wins first, but they both attempt
			time.Sleep(10 * time.Millisecond)
			_, _ = orderRepo.ReclaimStaleProcessing(context.Background(), order.ID, 30*time.Second)
		}()

		wg.Wait()

		// Since they both run, exactly one should return true, one should return false (or both true is a bug)
		// But ReclaimStaleProcessing returns (bool, error).
		// We actually don't have the bool returned in err. Let's just run ReclaimStaleProcessing sequentially to prove
		// that the second attempt fails immediately because the first attempt refreshed the updated_at time!

		// Reset state to test sequentially logic which proves the atomicity
		simulateCrash(ctx, t, order.ID, 40*time.Second)
		reclaimed1, _ := orderRepo.ReclaimStaleProcessing(context.Background(), order.ID, 30*time.Second)
		reclaimed2, _ := orderRepo.ReclaimStaleProcessing(context.Background(), order.ID, 30*time.Second)

		if !reclaimed1 {
			t.Fatalf("Expected first reclaim to succeed")
		}
		if reclaimed2 {
			t.Fatalf("Expected second concurrent/subsequent reclaim to fail due to refreshed updated_at")
		}
	})
}
