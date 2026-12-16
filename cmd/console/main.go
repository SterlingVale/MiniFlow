// Command console 启动 MiniFlow Web 控制台（静态前端 + REST API）。
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"miniflow/internal/cache"
	"miniflow/internal/config"
	"miniflow/internal/console"
	"miniflow/internal/logging"
	"miniflow/internal/store"
)

func main() {
	log := logging.Setup(config.Env("LOG_LEVEL", "info"), "console", config.Env("HTTP_LISTEN", ":8080"))

	dsn := config.Env("PG_DSN", "postgres://miniflow:miniflow@postgres:5432/miniflow?sslmode=disable")
	redisAddr := config.Env("REDIS_ADDR", "redis:6379")
	listen := config.Env("HTTP_LISTEN", ":8080")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := connectStore(ctx, dsn, log)
	if err != nil {
		log.Error("connect postgres failed", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	cacheClient := cache.New(cache.Config{
		Addr:     redisAddr,
		Password: config.Env("REDIS_PASSWORD", ""),
		DB:       config.EnvInt("REDIS_DB", 0),
	})
	defer cacheClient.Close()

	masterHTTP := config.EnvList("MASTER_HTTP_ADDRS", []string{"master1:8081", "master2:8081"})
	for i := range masterHTTP {
		masterHTTP[i] = strings.TrimSuffix(strings.TrimPrefix(masterHTTP[i], "http://"), "/")
	}
	srv := console.New(st, cacheClient, masterHTTP, log)

	httpServer := &http.Server{
		Addr:              listen,
		Handler:           accessLog(srv.Handler(), log),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("console listening", "addr", listen, "master_http_addrs", strings.Join(masterHTTP, ","))
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			log.Error("console server error", "err", err)
			os.Exit(1)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	log.Info("console stopped")
}

func accessLog(next http.Handler, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		if strings.HasPrefix(r.URL.Path, "/api/") {
			log.Debug("http request", "method", r.Method, "path", r.URL.Path, "status", rec.status, "dur_ms", time.Since(start).Milliseconds())
		}
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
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
