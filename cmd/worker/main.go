// Command worker 启动 MiniFlow Worker 节点：向 Master 上报心跳、接受任务下发并在独立进程组中执行。
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"miniflow/internal/cache"
	"miniflow/internal/config"
	"miniflow/internal/logging"
	"miniflow/internal/metrics"
	"miniflow/internal/store"
	"miniflow/internal/worker"
)

func main() {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker"
	}
	hostname = config.Env("WORKER_HOSTNAME", hostname)
	workerID := config.Env("WORKER_ID", hostname)
	log := logging.Setup(config.Env("LOG_LEVEL", "info"), "worker", workerID)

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

	cacheClient := cache.New(cache.Config{
		Addr:         redisAddr,
		Password:     config.Env("REDIS_PASSWORD", ""),
		DB:           config.EnvInt("REDIS_DB", 0),
		HeartbeatTTL: config.EnvDuration("HEARTBEAT_TTL", 30*time.Second),
	})
	defer cacheClient.Close()
	if err := cacheClient.Ping(ctx); err != nil {
		log.Warn("redis unreachable at startup; heartbeats will fall back to PostgreSQL", "err", err)
	}

	grpcListen := config.Env("GRPC_LISTEN", ":9090")
	advertise := config.Env("WORKER_ADVERTISE_ADDR", "")
	if advertise == "" {
		advertise = hostname + ":" + portOf(grpcListen)
	}
	metricsListen := config.Env("METRICS_LISTEN", ":9091")
	if metricsListen == "off" || metricsListen == "-" || metricsListen == "none" {
		metricsListen = ""
	}

	masters := config.EnvList("MASTER_ADDRS", []string{"master:9090"})
	if len(masters) == 0 {
		log.Warn("MASTER_ADDRS is empty; worker cannot report task status")
	}

	cfg := worker.Config{
		WorkerID:          workerID,
		Hostname:          hostname,
		AdvertiseAddr:     advertise,
		GrpcListen:        grpcListen,
		MetricsListen:     metricsListen,
		MasterAddrs:       masters,
		MaxConcurrency:    config.EnvInt("MAX_CONCURRENCY", 4),
		HeartbeatInterval: config.EnvDuration("HEARTBEAT_INTERVAL", 10*time.Second),
		HeartbeatTTL:      config.EnvDuration("HEARTBEAT_TTL", 30*time.Second),
		WorkDir:           config.Env("WORK_DIR", "/tmp/miniflow-worker"),
		MaxLogBytes:       config.EnvInt("MAX_LOG_BYTES", 64*1024),
	}

	rt := worker.New(cfg, st, cacheClient, metrics.NewWorkerMetrics(), log)
	log.Info("worker starting",
		"worker_id", workerID, "grpc_listen", grpcListen, "advertise_addr", advertise,
		"metrics_listen", metricsListen, "master_addrs", strings.Join(masters, ","),
		"max_concurrency", cfg.MaxConcurrency)

	if err := rt.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("worker exited with error", "err", err)
		os.Exit(1)
	}
	log.Info("worker stopped")
}

func portOf(listen string) string {
	if i := strings.LastIndex(listen, ":"); i >= 0 && i+1 < len(listen) {
		return listen[i+1:]
	}
	return "9090"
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

var _ = strconv.Itoa
