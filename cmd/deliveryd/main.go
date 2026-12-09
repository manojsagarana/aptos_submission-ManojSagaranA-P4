package main

import (
	"context"
	"database/sql"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/example/aptos-event-delivery/internal/api"
	"github.com/example/aptos-event-delivery/internal/breaker"
	"github.com/example/aptos-event-delivery/internal/delivery"
	"github.com/example/aptos-event-delivery/internal/ingest"
	"github.com/example/aptos-event-delivery/internal/observability"
	"github.com/example/aptos-event-delivery/internal/ratelimit"
	"github.com/example/aptos-event-delivery/internal/retry"
	"github.com/example/aptos-event-delivery/internal/signing"
	"github.com/example/aptos-event-delivery/internal/storage"
	"github.com/example/aptos-event-delivery/internal/transport"
	"github.com/example/aptos-event-delivery/internal/worker"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	rootContext, cancelRoot := context.WithCancel(context.Background())
	defer cancelRoot()
	var eventStore api.EventStore
	var deliverySource worker.Source
	var fanout func(delivery.Event, []delivery.Endpoint) error
	var replay func(string, string, string) (int, error)
	var registerEndpoint func(delivery.Endpoint) error
	var removeEndpoint func(string, string) error
	var listEndpoints func(string) ([]delivery.Endpoint, error)
	var reconcile func() error
	tenantWeights := make(map[string]int)
	var closeStore func() error
	if databaseURL := os.Getenv("DATABASE_URL"); databaseURL != "" {
		db, err := sql.Open("pgx", databaseURL)
		if err != nil {
			logger.Error("database open failed", "error", err)
			return
		}
		pingContext, cancelPing := context.WithTimeout(rootContext, 5*time.Second)
		err = db.PingContext(pingContext)
		cancelPing()
		if err != nil {
			logger.Error("database ping failed", "error", err)
			_ = db.Close()
			return
		}
		sqlStore, err := storage.NewSQLStore(db)
		if err != nil {
			logger.Error("database store setup failed", "error", err)
			_ = db.Close()
			return
		}
		tenantWeights, err = sqlStore.TenantWeights(rootContext)
		if err != nil {
			logger.Error("tenant weights load failed", "error", err)
			_ = db.Close()
			return
		}
		sqlIngest, err := storage.NewSQLIngestStore(sqlStore, rootContext)
		if err != nil {
			logger.Error("database ingest setup failed", "error", err)
			_ = db.Close()
			return
		}
		sqlSource, err := storage.NewSQLAdapter(sqlStore, rootContext)
		if err != nil {
			logger.Error("database worker setup failed", "error", err)
			_ = db.Close()
			return
		}
		eventStore = sqlIngest
		deliverySource = sqlSource
		fanout = func(event delivery.Event, endpoints []delivery.Endpoint) error {
			return sqlStore.EnqueueFanout(rootContext, event, endpoints)
		}
		replay = func(endpointID, tenantID, partitionKey string) (int, error) {
			count, err := sqlStore.Replay(rootContext, endpointID, tenantID, partitionKey, time.Now().UTC())
			return int(count), err
		}
		registerEndpoint = func(endpoint delivery.Endpoint) error {
			return sqlStore.UpsertEndpoint(rootContext, endpoint)
		}
		removeEndpoint = func(tenantID, endpointID string) error {
			return sqlStore.DisableEndpoint(rootContext, tenantID, endpointID)
		}
		listEndpoints = func(tenantID string) ([]delivery.Endpoint, error) {
			return sqlStore.ListEndpoints(rootContext, tenantID)
		}
		reconcile = func() error {
			_, err := sqlStore.ReconcileFanout(rootContext, 1000)
			return err
		}
		closeStore = db.Close
		logger.Info("using PostgreSQL delivery store")
	} else {
		ingestStore := ingest.NewStore()
		deliveryStore := storage.NewMemoryStore()
		eventStore = ingestStore
		deliverySource = deliveryStore
		fanout = deliveryStore.EnqueueFanout
		replay = deliveryStore.Replay
		closeStore = func() error { return nil }
		logger.Warn("DATABASE_URL is not set; using in-memory store")
	}
	defer closeStore()
	metrics := observability.NewMetrics()
	signer, err := configuredSigner()
	if err != nil {
		logger.Error("invalid signing configuration", "error", err)
		return
	}
	deliveryWorker, err := worker.New(deliverySource, transport.NewHTTP(nil), signer, worker.Config{
		ID:            envOr("WORKER_ID", "worker-1"),
		Concurrency:   envInt("WORKER_CONCURRENCY", 16),
		MaxAttempts:   envInt("MAX_ATTEMPTS", 8),
		LeaseDuration: 60 * time.Second,
		PollInterval:  20 * time.Millisecond,
		Retry:         retry.Policy{Base: time.Second, Max: 5 * time.Minute},
		RateLimit:     ratelimit.Config{RatePerSecond: 100, Burst: 20},
		Circuit:       breaker.Config{FailureThreshold: 5, FailureWindow: 10 * time.Second, OpenFor: 30 * time.Second},
		TenantWeights: tenantWeights,
	}, metrics)
	if err != nil {
		logger.Error("invalid worker configuration", "error", err)
		return
	}
	apiServer := api.New(eventStore, logger)
	apiServer.SetFanout(fanout)
	apiServer.SetDLQReplay(replay)
	if registerEndpoint != nil {
		apiServer.SetEndpointPersistence(registerEndpoint, removeEndpoint, listEndpoints)
	}
	apiServer.SetReady(deliveryWorker.Ready)
	apiServer.SetMetrics(metrics)
	server := &http.Server{Addr: envOr("HTTP_ADDR", ":8080"), Handler: apiServer.Handler()}
	workerDone := make(chan error, 1)
	go func() { workerDone <- deliveryWorker.Run(rootContext) }()
	if reconcile != nil {
		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				if err := reconcile(); err != nil && rootContext.Err() == nil {
					logger.Error("fanout reconciliation failed", "error", err)
				}
				select {
				case <-rootContext.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	serverDone := make(chan error, 1)

	go func() {
		logger.Info("delivery API listening", "addr", server.Addr)
		serverDone <- server.ListenAndServe()
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	select {
	case signal := <-stop:
		logger.Info("shutdown signal received", "signal", signal.String())
	case err := <-serverDone:
		if err != nil && err != http.ErrServerClosed {
			logger.Error("server stopped", "error", err)
		}
	}
	deliveryWorker.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
	select {
	case err := <-workerDone:
		if err != nil {
			logger.Error("worker stopped with error", "error", err)
		}
	case <-ctx.Done():
		cancelRoot()
		logger.Error("worker drain timed out")
	}
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envInt(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 1 {
		return fallback
	}
	return parsed
}

func configuredSigner() (*signing.Signer, error) {
	keys := []signing.Key{{ID: envOr("SIGNING_KEY_ID", "v1"), Secret: []byte(envOr("SIGNING_KEY_SECRET", "development-secret"))}}
	if secret := os.Getenv("SIGNING_KEY2_SECRET"); secret != "" {
		keys = append(keys, signing.Key{ID: envOr("SIGNING_KEY2_ID", "v2"), Secret: []byte(secret)})
	}
	return signing.New(keys...)
}
