// Command master 启动 MiniFlow Master 节点（Standby 模式待命，选主成功后成为 Active）。
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"miniflow/internal/cache"
	"miniflow/internal/config"
	"miniflow/internal/logging"
	"miniflow/internal/master"
	"miniflow/internal/metrics"
	"miniflow/internal/store"
)

func main() {
	masterID := config.Env("MASTER_ID", hostnameOr("master"))
	log := logging.Setup(config.Env("LOG_LEVEL", "info"), "master", masterID)

	dsn := config.Env("PG_DSN", "postgres://miniflow:miniflow@postgres:5432/miniflow?sslmode=disable")
	redisAddr := config.Env("REDIS_ADDR", "redis:6379")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := connectStore(ctx, dsn, log)
	if err != nil {
		log.Error("connect postgres failed", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	if config.EnvBool("RUN_MIGRATIONS", true) {
		if err := migrateWithRetry(ctx, st, log); err != nil {
			log.Error("migrate failed", "err", err)
			os.Exit(1)
		}
	}

	cacheClient := cache.New(cache.Config{
		Addr:         redisAddr,
		Password:     config.Env("REDIS_PASSWORD", ""),
		DB:           config.EnvInt("REDIS_DB", 0),
		LeaderTTL:    config.EnvDuration("LEADER_TTL", 10*time.Second),
		HeartbeatTTL: config.EnvDuration("WORKER_TIMEOUT", 30*time.Second),
	})
	defer cacheClient.Close()
	if err := cacheClient.Ping(ctx); err != nil {
		log.Warn("redis unreachable at startup; running in degraded mode (PG remains source of truth)", "err", err)
	}

	cfg := master.Config{
		DSN:                   dsn,
		MasterID:              masterID,
		GrpcListen:            config.Env("GRPC_LISTEN", ":9090"),
		GrpcAdvertise:         config.Env("GRPC_ADVERTISE", ""),
		HTTPListen:            config.Env("HTTP_LISTEN", ":8081"),
		HTTPAdvertise:         config.Env("HTTP_ADVERTISE", ""),
		LockID:                int64(config.EnvInt("ELECTION_LOCK_ID", 0)),
		ElectionRetryInterval: config.EnvDuration("ELECTION_RETRY_INTERVAL", time.Second),
		KeepaliveInterval:     config.EnvDuration("KEEPALIVE_INTERVAL", 2*time.Second),
		LeaderTTL:             config.EnvDuration("LEADER_TTL", 10*time.Second),
		DetectorInterval:      config.EnvDuration("DETECTOR_INTERVAL", 5*time.Second),
		WorkerTimeout:         config.EnvDuration("WORKER_TIMEOUT", 30*time.Second),
		DispatchWorkers:       config.EnvInt("DISPATCH_WORKERS", 8),
		DispatchTimeout:       config.EnvDuration("DISPATCH_TIMEOUT", 3*time.Second),
		NoWorkerBackoff:       config.EnvDuration("NO_WORKER_BACKOFF", 25*time.Millisecond),
		RetryBackoff:          config.EnvDuration("RETRY_BACKOFF", 50*time.Millisecond),
		QueueCapacity:         config.EnvInt("QUEUE_CAPACITY", 20000),
		ReconcileInterval:     config.EnvDuration("RECONCILE_INTERVAL", 10*time.Second),
		CronReloadInterval:    config.EnvDuration("CRON_RELOAD_INTERVAL", 15*time.Second),
		DisableCron:           config.EnvBool("DISABLE_CRON", false),
		DisableInitialRecover: config.EnvBool("DISABLE_INITIAL_RECOVER", false),
	}

	rt := master.New(cfg, st, cacheClient, metrics.NewMasterMetrics(), log)
	log.Info("master starting",
		"grpc_listen", cfg.GrpcListen, "http_listen", cfg.HTTPListen,
		"election_retry", cfg.ElectionRetryInterval.String(), "worker_timeout", cfg.WorkerTimeout.String())

	if err := rt.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("master exited with error", "err", err)
		os.Exit(1)
	}
	log.Info("master stopped")
}

func hostnameOr(def string) string {
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return def
}

func connectStore(ctx context.Context, dsn string, log *slog.Logger) (*store.Store, error) {
	var lastErr error
	for i := 0; i < 30; i++ {
		st, err := store.New(ctx, dsn)
		if err == nil {
			return st, nil
		}
		lastErr = err
		log.Warn("waiting for postgres", "attempt", i+1, "err", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return nil, lastErr
}

func migrateWithRetry(ctx context.Context, st *store.Store, log *slog.Logger) error {
	var lastErr error
	for i := 0; i < 15; i++ {
		if err := st.Migrate(ctx); err == nil {
			log.Info("database migrations applied")
			return nil
		} else {
			lastErr = err
			log.Warn("migration attempt failed, retrying", "attempt", i+1, "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return lastErr
}
