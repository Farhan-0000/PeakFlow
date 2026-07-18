package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"peakflow/internal/cache"
	"peakflow/internal/db"
	"peakflow/internal/repository"
	"peakflow/internal/service"
)

func TestProductService_CacheAside(t *testing.T) {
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

	// Try to connect to local Redis
	redisClient, err := cache.ConnectRedis(ctx, "redis://localhost:6379/0")
	if err != nil {
		t.Skipf("Redis not available: %v", err)
	}
	defer redisClient.Close()

	// Given
	productRepo := repository.NewProductRepository(dbPool)
	productService := service.NewProductService(productRepo, redisClient)

	// Assuming the seed data has '00000000-0000-0000-0000-000000000001'
	testID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	cacheKey := "product:" + testID.String()

	// Clear cache before test
	redisClient.Del(ctx, cacheKey)

	// When - First call (Cache Miss)
	start := time.Now()
	p1, err := productService.GetByID(ctx, testID)
	if err != nil {
		t.Fatalf("Failed to fetch product on cache miss: %v", err)
	}
	t.Logf("Cache miss took: %v", time.Since(start))

	if p1.Name != "Margherita Pizza" {
		t.Errorf("Expected Margherita Pizza, got %s", p1.Name)
	}

	// Wait briefly for async cache set if we made it async, but it's sync right now.

	// When - Second call (Cache Hit)
	start = time.Now()
	p2, err := productService.GetByID(ctx, testID)
	if err != nil {
		t.Fatalf("Failed to fetch product on cache hit: %v", err)
	}
	t.Logf("Cache hit took: %v", time.Since(start))

	if p2.Name != p1.Name {
		t.Errorf("Expected %s, got %s", p1.Name, p2.Name)
	}
}

// Ensure MockRepo doesn't strictly need to implement a full interface if we refactor,
// but since ProductService depends on *repository.ProductRepository,
// writing a true unit test requires extracting an interface.
// For the MVP, we will just write a simple integration test that skips if Redis isn't running.
