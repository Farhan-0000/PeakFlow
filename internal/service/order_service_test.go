package service_test

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	"peakflow/internal/db"
	"peakflow/internal/domain"
	"peakflow/internal/repository"
	"peakflow/internal/service"
)

func TestOrderService_Idempotency(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	ctx := context.Background()

	// Try to connect to local DB
	dbPool, err := db.ConnectPostgres(ctx, "postgres://postgres:postgres@localhost:5432/peakflow?sslmode=disable")
	if err != nil {
		t.Skipf("Database not available: %v", err)
	}
	defer dbPool.Close()

	productRepo := repository.NewProductRepository(dbPool)
	orderRepo := repository.NewOrderRepository(dbPool)
	orderService := service.NewOrderService(orderRepo, productRepo)

	// Use seeded product (Margherita Pizza)
	seededProductID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	items := []domain.OrderItem{
		{ProductID: seededProductID, Quantity: 2},
	}

	idempotencyKey := uuid.New().String()

	t.Run("Missing Idempotency Key", func(t *testing.T) {
		_, err := orderService.CreateOrder(ctx, "", items)
		if err == nil {
			t.Fatal("Expected error for missing idempotency key")
		}
	})

	t.Run("Invalid Product", func(t *testing.T) {
		invalidItems := []domain.OrderItem{{ProductID: uuid.New(), Quantity: 1}}
		_, err := orderService.CreateOrder(ctx, uuid.New().String(), invalidItems)
		if err == nil {
			t.Fatal("Expected error for invalid product")
		}
	})

	t.Run("Successful Creation", func(t *testing.T) {
		order, err := orderService.CreateOrder(ctx, idempotencyKey, items)
		if err != nil {
			t.Fatalf("Failed to create order: %v", err)
		}
		if order.Status != domain.OrderStatusPending {
			t.Errorf("Expected PENDING, got %s", order.Status)
		}
	})

	t.Run("Duplicate Sequential Request", func(t *testing.T) {
		order, err := orderService.CreateOrder(ctx, idempotencyKey, items)
		if err != nil {
			t.Fatalf("Failed to handle duplicate request: %v", err)
		}
		if order.IdempotencyKey != idempotencyKey {
			t.Errorf("Expected idempotency key %s, got %s", idempotencyKey, order.IdempotencyKey)
		}
	})

	t.Run("Concurrent Duplicate Requests", func(t *testing.T) {
		concurrentKey := uuid.New().String()
		var wg sync.WaitGroup
		concurrencyLevel := 5

		results := make(chan *domain.Order, concurrencyLevel)
		errs := make(chan error, concurrencyLevel)

		for i := 0; i < concurrencyLevel; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				o, e := orderService.CreateOrder(ctx, concurrentKey, items)
				if e != nil {
					errs <- e
				} else {
					results <- o
				}
			}()
		}

		wg.Wait()
		close(results)
		close(errs)

		if len(errs) > 0 {
			t.Fatalf("Encountered errors during concurrent creation: %v", <-errs)
		}

		var firstOrderID uuid.UUID
		for o := range results {
			if firstOrderID == uuid.Nil {
				firstOrderID = o.ID
			} else if o.ID != firstOrderID {
				t.Errorf("Expected all concurrent requests to return same order ID %s, but got %s", firstOrderID, o.ID)
			}
		}
	})
}
