package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/vldmoraru/job-runner-go/internal/executors"
	"github.com/vldmoraru/job-runner-go/internal/httpapi"
	"github.com/vldmoraru/job-runner-go/internal/queue"
	"github.com/vldmoraru/job-runner-go/internal/repo/memory"
	"github.com/vldmoraru/job-runner-go/internal/service"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	port := envOrDefault("PORT", "8080")
	workerCount := envIntOrDefault("WORKER_COUNT", 4)
	queueSize := envIntOrDefault("QUEUE_SIZE", 100)
	jobTimeout := envDurationOrDefault("JOB_TIMEOUT", 30*time.Second)
	shutdownGrace := envDurationOrDefault("SHUTDOWN_GRACE", 15*time.Second)

	cfg := service.Config{
		WorkerCount:   workerCount,
		QueueSize:     queueSize,
		JobTimeout:    jobTimeout,
		ShutdownGrace: shutdownGrace,
	}

	store := memory.NewStore()
	q := queue.New(cfg.QueueSize)

	reg := executors.NewRegistry()
	reg.Register("fetch_url", executors.FetchURL)

	svc := service.New(cfg, store, q, reg, logger)

	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()
	svc.Start(rootCtx)

	router := httpapi.NewRouter(svc)

	srv := &http.Server{
		Addr:         ":" + port,
		Handler:      router,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("server starting", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Info("received signal, shutting down", "signal", sig.String())
	case err := <-errCh:
		if err != nil {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", "error", err)
	}

	svc.Stop()
	rootCancel()

	logger.Info("shutdown complete")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		slog.Warn("invalid env var, using default", "key", key, "value", v, "default", fallback)
		return fallback
	}
	return n
}

func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		slog.Warn("invalid env var, using default", "key", key, "value", v, "default", fallback)
		return fallback
	}
	return d
}
