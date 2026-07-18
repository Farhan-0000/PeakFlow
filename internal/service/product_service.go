package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"peakflow/internal/domain"
	"peakflow/internal/repository"
)

type ProductService struct {
	repo  *repository.ProductRepository
	cache *redis.Client
}

func NewProductService(repo *repository.ProductRepository, cache *redis.Client) *ProductService {
	return &ProductService{
		repo:  repo,
		cache: cache,
	}
}

func (s *ProductService) GetAll(ctx context.Context) ([]domain.Product, error) {
	// Not caching the list for now, just fallback to repo
	return s.repo.GetAll(ctx)
}

func (s *ProductService) GetByID(ctx context.Context, id uuid.UUID) (*domain.Product, error) {
	cacheKey := fmt.Sprintf("product:%s", id)

	// 1. Check Redis
	cachedData, err := s.cache.Get(ctx, cacheKey).Result()
	if err == nil {
		var p domain.Product
		if err := json.Unmarshal([]byte(cachedData), &p); err == nil {
			slog.Debug("Product cache hit", "product_id", id)
			return &p, nil
		}
	} else if err != redis.Nil {
		slog.Error("Redis error on get", "error", err, "product_id", id)
	}

	slog.Debug("Product cache miss", "product_id", id)

	// 2. Cache miss, query PostgreSQL
	p, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}

	// 3. Store in Redis
	jsonData, err := json.Marshal(p)
	if err == nil {
		// Reasonable TTL e.g. 5 minutes
		if err := s.cache.Set(ctx, cacheKey, jsonData, 5*time.Minute).Err(); err != nil {
			slog.Error("Redis error on set", "error", err, "product_id", id)
		}
	}

	return p, nil
}
