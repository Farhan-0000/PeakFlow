package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/twmb/franz-go/pkg/kgo"

	"peakflow/internal/config"
	"peakflow/internal/db"
	"peakflow/internal/logger"
	"peakflow/internal/repository"
	"peakflow/internal/service"
)

type KafkaEventPublisher struct {
	client *kgo.Client
}

func (p *KafkaEventPublisher) Publish(ctx context.Context, topic string, key []byte, value []byte) error {
	record := &kgo.Record{
		Topic: topic,
		Key:   key,
		Value: value,
	}
	return p.client.ProduceSync(ctx, record).FirstErr()
}

func main() {
	cfg := config.Load()
	logger.Init(cfg.AppEnv)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Connect to Database
	dbPool, err := db.ConnectPostgres(ctx, cfg.DatabaseURL)
	if err != nil {
		slog.Error("Failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer dbPool.Close()

	orderRepo := repository.NewOrderRepository(dbPool)

	// Connect to Kafka
	kafkaClient, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers),
		kgo.ConsumerGroup("peakflow_worker_group"),
		kgo.ConsumeTopics("orders.created", "orders.retry"), // Consume both topics
		kgo.DisableAutoCommit(),                             // Enforce manual offset committing for at-least-once guarantee
	)
	if err != nil {
		slog.Error("Failed to connect to Kafka", "error", err)
		os.Exit(1)
	}
	defer kafkaClient.Close()

	publisher := &KafkaEventPublisher{client: kafkaClient}
	processor := service.NewWorkerProcessor(orderRepo, publisher)

	slog.Info("Worker started, waiting for events...")

	for {
		fetches := kafkaClient.PollFetches(ctx)
		if fetches.IsClientClosed() {
			break
		}

		fetches.EachError(func(topic string, partition int32, err error) {
			slog.Error("Fetch error", "topic", topic, "partition", partition, "error", err)
		})

		fetches.EachRecord(func(record *kgo.Record) {
			err := processor.ProcessRecord(ctx, record)
			if err == nil {
				// Commit the specific record offset only if processing completely succeeded
				// (either by business success, safe idempotent skip, or successful routing to DLQ/Retry)
				if commitErr := kafkaClient.CommitRecords(ctx, record); commitErr != nil {
					slog.Error("Failed to commit offset", "error", commitErr)
				}
			} else {
				slog.Error("Record processing failed permanently, offset NOT committed", "error", err, "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
			}
		})
	}

	slog.Info("Worker stopped")
}
