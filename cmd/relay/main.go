package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Emircan-b/relay/internal/api"
	"github.com/Emircan-b/relay/internal/config"
	"github.com/Emircan-b/relay/internal/dashboard"
	"github.com/Emircan-b/relay/internal/handler"
	"github.com/Emircan-b/relay/internal/metrics"
	"github.com/Emircan-b/relay/internal/store"
	"github.com/Emircan-b/relay/internal/worker"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	// Run database migrations.
	if err := runMigrations(cfg.DatabaseURL); err != nil {
		return fmt.Errorf("running migrations: %w", err)
	}
	logger.Info("migrations applied")

	// Connect to PostgreSQL.
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connecting to database: %w", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("pinging database: %w", err)
	}
	logger.Info("connected to database")

	// Initialize store.
	jobStore := store.NewPostgresStore(pool)

	// Initialize Prometheus metrics.
	promRegistry := prometheus.NewRegistry()
	m := metrics.NewMetrics(promRegistry)

	// Register job handlers.
	registry := handler.NewRegistry()
	registry.Register("send_email", &handler.SendEmailHandler{Logger: logger})
	registry.Register("generate_report", &handler.GenerateReportHandler{Logger: logger})
	registry.Register("resize_image", &handler.ResizeImageHandler{Logger: logger})

	// Set up worker pool.
	workerPool := worker.NewPool(jobStore, registry, logger, m)
	for name, qCfg := range cfg.Queues {
		workerPool.AddQueue(name, qCfg.Concurrency, qCfg.PollInterval)
	}

	// Start workers in background.
	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()

	workerDone := make(chan error, 1)
	go func() {
		workerDone <- workerPool.Start(workerCtx)
	}()
	logger.Info("worker pool started")

	// Set up HTTP server.
	apiRouter := api.NewRouter(jobStore, logger, m)
	dashHandler := dashboard.NewHandler(jobStore, logger)

	mux := http.NewServeMux()
	mux.Handle("/", apiRouter)
	mux.Handle("GET /dashboard", dashHandler)
	mux.Handle("GET /metrics", promhttp.HandlerFor(promRegistry, promhttp.HandlerOpts{}))

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.ServerPort),
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Start server in background.
	srvErr := make(chan error, 1)
	go func() {
		logger.Info("starting server", "port", cfg.ServerPort)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			srvErr <- err
		}
		close(srvErr)
	}()

	// Wait for shutdown signal or fatal error.
	select {
	case err := <-srvErr:
		return fmt.Errorf("server error: %w", err)
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	// Graceful shutdown sequence:
	// 1. Stop accepting HTTP requests.
	// 2. Stop workers (drain in-flight jobs).
	// 3. Close DB pool.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", "error", err)
	}

	workerCancel()
	select {
	case err := <-workerDone:
		if err != nil {
			logger.Error("worker pool shutdown error", "error", err)
		}
	case <-shutdownCtx.Done():
		logger.Error("worker pool shutdown timed out")
	}

	logger.Info("shutdown complete")
	return nil
}

func runMigrations(databaseURL string) error {
	m, err := migrate.New("file://migrations", databaseURL)
	if err != nil {
		return fmt.Errorf("creating migrator: %w", err)
	}
	defer m.Close()

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("applying migrations: %w", err)
	}
	return nil
}
