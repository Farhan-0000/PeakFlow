package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"peakflow/internal/domain"
	"peakflow/internal/repository"
)

var ErrInvalidRequest = errors.New("invalid request")

type OrderService struct {
	orderRepo   *repository.OrderRepository
	productRepo *repository.ProductRepository
}

func NewOrderService(orderRepo *repository.OrderRepository, productRepo *repository.ProductRepository) *OrderService {
	return &OrderService{
		orderRepo:   orderRepo,
		productRepo: productRepo,
	}
}

func (s *OrderService) CreateOrder(ctx context.Context, idempotencyKey string, items []domain.OrderItem) (*domain.Order, error) {
	if idempotencyKey == "" {
		return nil, fmt.Errorf("%w: Idempotency-Key is mandatory", ErrInvalidRequest)
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("%w: order must have at least one item", ErrInvalidRequest)
	}

	// Calculate total price and validate products
	totalAmount := 0
	var validatedItems []domain.OrderItem

	for _, reqItem := range items {
		if reqItem.Quantity <= 0 {
			return nil, fmt.Errorf("%w: invalid quantity %d for product %s", ErrInvalidRequest, reqItem.Quantity, reqItem.ProductID)
		}

		product, err := s.productRepo.GetByID(ctx, reqItem.ProductID)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return nil, fmt.Errorf("%w: product %s not found", ErrInvalidRequest, reqItem.ProductID)
			}
			return nil, fmt.Errorf("failed to get product: %w", err)
		}

		if !product.Available {
			return nil, fmt.Errorf("%w: product %s is not available", ErrInvalidRequest, product.Name)
		}

		validatedItems = append(validatedItems, domain.OrderItem{
			ProductID: product.ID,
			Quantity:  reqItem.Quantity,
			UnitPrice: product.Price, // Server-side pricing
		})
		totalAmount += product.Price * reqItem.Quantity
	}

	newOrder := &domain.Order{
		Status:         domain.OrderStatusPending,
		TotalAmount:    totalAmount,
		Items:          validatedItems,
		IdempotencyKey: idempotencyKey,
	}

	err := s.orderRepo.CreateOrder(ctx, newOrder)
	if err != nil {
		// Catch PostgreSQL unique violation (code 23505) for idempotency_key
		if strings.Contains(err.Error(), "23505") || strings.Contains(err.Error(), "duplicate key value") {
			// A concurrent request already created this order. Fetch and return it.
			existingOrder, fetchErr := s.orderRepo.GetByIdempotencyKey(ctx, idempotencyKey)
			if fetchErr != nil {
				return nil, fmt.Errorf("failed to fetch existing order after idempotency conflict: %w", fetchErr)
			}
			return existingOrder, nil
		}
		return nil, fmt.Errorf("failed to create order: %w", err)
	}

	return newOrder, nil
}
