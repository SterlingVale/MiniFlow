// Package heartbeat 实现 Worker 心跳通道（只证明节点进程存活 + 上报负载）。
//
// 心跳与任务超时是两条完全独立的通道：
//   - 心跳每 Interval（默认 10s）上报一次：写 Redis（HSET + EXPIRE 30s）并 upsert PostgreSQL
//     worker_registry（Redis 丢失时 Master 仍可凭 PG last_heartbeat 判定存活）；
//   - 任务是否超时只看 task_execution.timeout_seconds，与心跳无关，长任务不会被误杀。
package heartbeat

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"miniflow/internal/cache"
	"miniflow/internal/metrics"
	"miniflow/internal/store"
)

// Snapshot 是每次心跳采集的本节点负载快照。
type Snapshot struct {
	ActiveTasks    int
	MaxConcurrency int
}

// Config 是心跳循环配置。
type Config struct {
	WorkerID string
	Host     string
	Addr     string
	Interval time.Duration
	TTL      time.Duration

	Store    *store.Store
	Cache    *cache.Client
	Metrics  *metrics.WorkerMetrics
	Snapshot func() Snapshot
	Log      *slog.Logger
}

// Looper 是心跳循环器。
type Looper struct {
	cfg    Config
	notify chan struct{}
	lastOK atomic.Int64 // 最近一次心跳成功的时间（unix nano）
	log    *slog.Logger
}

// New 创建 Looper。
func New(cfg Config) *Looper {
	if cfg.Interval <= 0 {
		cfg.Interval = 10 * time.Second
	}
	if cfg.TTL <= 0 {
		cfg.TTL = 3 * cfg.Interval
		if cfg.TTL < 30*time.Second {
			cfg.TTL = 30 * time.Second
		}
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	l := &Looper{
		cfg:    cfg,
		notify: make(chan struct{}, 1),
		log:    cfg.Log.With("module", "heartbeat"),
	}
	l.lastOK.Store(time.Now().UnixNano())
	return l
}

// Notify 请求立即发送一次心跳（任务开始/结束时调用，让 Master 的负载视图及时更新）。
func (l *Looper) Notify() {
	select {
	case l.notify <- struct{}{}:
	default:
	}
}

// Run 阻塞运行心跳循环直到 ctx 取消（退出时不主动删除心跳，由 TTL 过期；优雅下线由 Worker 调用 MarkOffline）。
func (l *Looper) Run(ctx context.Context) {
	l.beat(ctx)
	ticker := time.NewTicker(l.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.beat(ctx)
		case <-l.notify:
			l.beat(ctx)
		}
	}
}

// beat 发送一次心跳。
func (l *Looper) beat(ctx context.Context) {
	var snap Snapshot
	if l.cfg.Snapshot != nil {
		snap = l.cfg.Snapshot()
	}
	cpu, mem := readSystemStats()
	now := time.Now()

	cacheOK, pgOK := true, true
	if l.cfg.Cache != nil {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		err := l.cfg.Cache.SetHeartbeat(cctx, cache.Heartbeat{
			WorkerID:       l.cfg.WorkerID,
			Host:           l.cfg.Host,
			Addr:           l.cfg.Addr,
			ActiveTasks:    snap.ActiveTasks,
			MaxConcurrency: snap.MaxConcurrency,
			CPUPercent:     cpu,
			MemPercent:     mem,
			Timestamp:      now.UnixMilli(),
		})
		cancel()
		if err != nil {
			cacheOK = false
			l.log.Debug("write redis heartbeat failed (degrade to postgres only)", "err", err)
		}
	}
	if l.cfg.Store != nil {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := l.cfg.Store.UpsertWorkerHeartbeat(pctx, store.WorkerHeartbeat{
			WorkerID:       l.cfg.WorkerID,
			Host:           l.cfg.Host,
			Addr:           l.cfg.Addr,
			ActiveTasks:    snap.ActiveTasks,
			MaxConcurrency: snap.MaxConcurrency,
			Status:         store.WorkerAlive,
		})
		cancel()
		if err != nil {
			pgOK = false
			if ctx.Err() == nil {
				l.log.Warn("write postgres heartbeat failed", "err", err)
			}
		}
	}

	if l.cfg.Metrics != nil {
		l.cfg.Metrics.ActiveTasks.WithLabelValues(l.cfg.WorkerID).Set(float64(snap.ActiveTasks))
		if cacheOK || pgOK {
			l.lastOK.Store(now.UnixNano())
			l.cfg.Metrics.HeartbeatAge.Set(0)
		} else {
			age := float64(time.Since(time.Unix(0, l.lastOK.Load())).Seconds())
			l.cfg.Metrics.HeartbeatAge.Set(age)
		}
	}
}

// DeleteRedisHeartbeat 在优雅退出时清理 Redis 心跳键（Master 会更快发现节点下线）。
func (l *Looper) DeleteRedisHeartbeat(ctx context.Context) {
	if l.cfg.Cache == nil {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_ = l.cfg.Cache.DeleteHeartbeat(cctx, l.cfg.WorkerID)
}
