package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/twmb/franz-go/pkg/kgo"

	"peakflow/internal/api/handlers"
	"peakflow/internal/cache"
	"peakflow/internal/config"
	"peakflow/internal/db"
	"peakflow/internal/logger"
	"peakflow/internal/repository"
	"peakflow/internal/service"
)

func main() {
	cfg := config.Load()
	logger.Init(cfg.AppEnv)

	slog.Info("Starting API server", "port", cfg.APIPort, "env", cfg.AppEnv)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Connect to Postgres
	dbPool, err := db.ConnectPostgres(ctx, cfg.DatabaseURL)
	if err != nil {
		slog.Error("Failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer dbPool.Close()

	// Connect to Redis
	redisClient, err := cache.ConnectRedis(ctx, cfg.RedisURL)
	if err != nil {
		slog.Error("Failed to connect to redis", "error", err)
		os.Exit(1)
	}
	defer redisClient.Close()

	// Connect to Kafka
	kafkaClient, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers),
		kgo.AllowAutoTopicCreation(), // For MVP convenience
	)
	if err != nil {
		slog.Error("Failed to connect to Kafka", "error", err)
		os.Exit(1)
	}
	defer kafkaClient.Close()

	// Init Repos & Services
	productRepo := repository.NewProductRepository(dbPool)
	orderRepo := repository.NewOrderRepository(dbPool)
	outboxRepo := repository.NewOutboxRepository(dbPool)

	productService := service.NewProductService(productRepo, redisClient)
	orderService := service.NewOrderService(orderRepo, productRepo)

	// Start Outbox Relay (500ms poll interval for responsive demo)
	outboxRelay := service.NewOutboxRelay(outboxRepo, kafkaClient, 500*time.Millisecond)
	go outboxRelay.Start(ctx)

	// Init Handlers
	productHandler := handlers.NewProductHandler(productService)
	orderHandler := handlers.NewOrderHandler(orderRepo, orderService)

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})

	r.Get("/products", productHandler.GetAll)
	r.Get("/products/{id}", productHandler.GetByID)

	r.Post("/orders", orderHandler.Create)
	r.Get("/orders/{id}", orderHandler.GetByID)

	server := &http.Server{
		Addr:    fmt.Sprintf(":%s", cfg.APIPort),
		Handler: r,
	}

	go func() {
		slog.Info("Starting API server", "port", cfg.APIPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("API server failed", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	slog.Info("Shutting down gracefully, press Ctrl+C again to force")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		slog.Error("API server forced to shutdown", "error", err)
	}

	slog.Info("API server exiting")
}
