package service

import (
	"context"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"peakflow/internal/repository"
)

type OutboxRelay struct {
	repo        *repository.OutboxRepository
	kafkaClient *kgo.Client
	interval    time.Duration
}

func NewOutboxRelay(repo *repository.OutboxRepository, kafkaClient *kgo.Client, interval time.Duration) *OutboxRelay {
	return &OutboxRelay{
		repo:        repo,
		kafkaClient: kafkaClient,
		interval:    interval,
	}
}

func (r *OutboxRelay) Start(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("Outbox Relay shutting down")
			return
		case <-ticker.C:
			r.processBatch(ctx)
		}
	}
}

func (r *OutboxRelay) processBatch(ctx context.Context) {
	events, err := r.repo.GetUnpublishedEvents(ctx, 100) // process in batches of 100
	if err != nil {
		slog.Error("Failed to fetch unpublished events", "error", err)
		return
	}

	for _, event := range events {
		record := &kgo.Record{
			Topic: "orders.created",
			Key:   []byte(event.AggregateID.String()),
			Value: event.Payload,
		}

		// Produce synchronously for simplicity in this MVP,
		// but passing context so it can be canceled.
		// Wait... using ProduceSync blocks. Produce with callback is faster but more complex.
		// For MVP, ProduceSync is fine, or Produce with a simple sync wait group.

		err := r.kafkaClient.ProduceSync(ctx, record).FirstErr()
		if err != nil {
			slog.Error("Failed to publish event to Kafka", "event_id", event.ID, "topic", "orders.created", "error", err)
			continue // Skip marking as published, try again later
		}

		// Successfully published, now mark published
		if err := r.repo.MarkPublished(ctx, event.ID.String()); err != nil {
			slog.Error("Failed to mark event as published (duplicate Kafka message may occur)", "event_id", event.ID, "error", err)
		} else {
			slog.Debug("Outbox event published", "event_id", event.ID, "topic", "orders.created")
		}
	}
}
