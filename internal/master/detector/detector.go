// Package detector 实现 Master 侧的 Failure Detector（每 5s 扫描一次）。
//
// 两条故障检测通道严格分离：
//  1. 节点心跳（只判断 Worker 进程存活）：Worker 每 10s 写 Redis(EX 30s) + PG worker_registry；
//     超过 WorkerTimeout（默认 30s）未更新 → 标记 DEAD → 其上 DISPATCHED/RUNNING 任务漂移重试。
//  2. 任务级超时（只看任务自己的 timeout_seconds）：RUNNING 从 started_at 起算、DISPATCHED 从
//     dispatched_at 起算；超时 → CAS TIMEOUT → 通知 Worker kill 子进程 → 重试/失败。
//
// 长任务（如 2 小时）只要 heartbeat 正常且 timeout_seconds 设置合理，就不会被节点心跳误杀。
package detector

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"miniflow/internal/cache"
	"miniflow/internal/metrics"
	"miniflow/internal/store"
)

// Hooks 是 Detector 对调度核心的回调（由 scheduler.Scheduler 实现）。
type Hooks interface {
	// FailActiveTask 把活跃任务 CAS 到 FAILED/TIMEOUT 并走重试/终态流程。
	FailActiveTask(ctx context.Context, task *store.TaskExecution, newStatus, reason string)
}

// Config 是 Detector 配置。
type Config struct {
	Interval      time.Duration
	WorkerTimeout time.Duration
}

// Detector 是故障检测器。
type Detector struct {
	cfg      Config
	store    *store.Store
	cache    *cache.Client
	metrics  *metrics.MasterMetrics
	log      *slog.Logger
	token    func() int64
	onFenced func(reason string)
	hooks    Hooks
}

// New 创建 Detector。
func New(st *store.Store, c *cache.Client, m *metrics.MasterMetrics, log *slog.Logger, cfg Config, token func() int64, onFenced func(string), hooks Hooks) *Detector {
	if cfg.Interval <= 0 {
		cfg.Interval = 5 * time.Second
	}
	if cfg.WorkerTimeout <= 0 {
		cfg.WorkerTimeout = 30 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	return &Detector{
		cfg:      cfg,
		store:    st,
		cache:    c,
		metrics:  m,
		log:      log.With("module", "detector"),
		token:    token,
		onFenced: onFenced,
		hooks:    hooks,
	}
}

// Run 阻塞运行检测循环直到 ctx 取消。
func (d *Detector) Run(ctx context.Context) {
	d.ScanOnce(ctx)
	ticker := time.NewTicker(d.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.ScanOnce(ctx)
		}
	}
}

// ScanOnce 执行一轮完整扫描：Worker 存活 → 孤儿任务漂移 → 任务超时。
// 导出以便单测/集成测试直接驱动。
func (d *Detector) ScanOnce(ctx context.Context) {
	if d.token() == 0 {
		return
	}
	d.checkWorkers(ctx)
	d.sweepOrphanTasks(ctx)
	d.checkTaskTimeouts(ctx)
}

// checkWorkers 检查节点心跳。
func (d *Detector) checkWorkers(ctx context.Context) {
	workers, err := d.store.ListWorkers(ctx)
	if err != nil {
		d.log.Warn("list workers failed", "err", err)
		return
	}
	// Redis 心跳（加速信息）：仅用于取较新的时间戳，Redis 不可用时自动忽略。
	redisHB := make(map[string]int64)
	if d.cache != nil {
		if hbs, err := d.cache.ListHeartbeats(ctx); err == nil {
			for _, hb := range hbs {
				redisHB[hb.WorkerID] = hb.Timestamp
			}
		}
	}
	now := time.Now()
	alive := 0
	for _, w := range workers {
		if w.Status != store.WorkerAlive {
			continue
		}
		var lastBeat time.Time
		if w.LastHeartbeat != nil {
			lastBeat = *w.LastHeartbeat
		}
		if ts, ok := redisHB[w.WorkerID]; ok && ts > 0 {
			if rt := time.UnixMilli(ts); rt.After(lastBeat) {
				lastBeat = rt
			}
		}
		age := now.Sub(lastBeat)
		if age < 0 {
			age = 0
		}
		if d.metrics != nil {
			d.metrics.WorkerHeartbeatAge.WithLabelValues(w.WorkerID).Set(age.Seconds())
		}
		if age <= d.cfg.WorkerTimeout {
			alive++
			continue
		}
		// 心跳超时：CAS ALIVE -> DEAD（带 Fencing 守卫）
		dead, err := d.store.MarkWorkerDead(ctx, w.WorkerID, d.token(), now.Add(-d.cfg.WorkerTimeout))
		if errors.Is(err, store.ErrFenced) {
			d.fenced("mark worker dead rejected by fencing token")
			return
		}
		if err != nil {
			d.log.Warn("mark worker dead failed", "worker_id", w.WorkerID, "err", err)
			continue
		}
		if dead {
			d.log.Warn("worker heartbeat timeout, marked DEAD",
				"worker_id", w.WorkerID, "heartbeat_age", age.String(), "timeout", d.cfg.WorkerTimeout.String())
		}
	}
	if d.metrics != nil {
		d.metrics.WorkersAlive.Set(float64(alive))
	}
}

// sweepOrphanTasks 漂移“所属 Worker 已 DEAD/不存在”的活跃任务。
func (d *Detector) sweepOrphanTasks(ctx context.Context) {
	tasks, err := d.store.ListOrphanActiveTasks(ctx)
	if err != nil {
		d.log.Warn("list orphan tasks failed", "err", err)
		return
	}
	for _, t := range tasks {
		if d.token() == 0 {
			return
		}
		workerID := "<none>"
		if t.WorkerID != nil {
			workerID = *t.WorkerID
		}
		d.log.Warn("drifting task from dead worker",
			"execution_id", t.ExecutionID, "instance_id", t.InstanceID, "node", t.NodeName, "worker_id", workerID)
		d.hooks.FailActiveTask(ctx, t, store.TaskFailed, "worker lost: "+workerID)
	}
}

// checkTaskTimeouts 任务级超时：只看 timeout_seconds，与心跳无关。
func (d *Detector) checkTaskTimeouts(ctx context.Context) {
	tasks, err := d.store.ListTimedOutTasks(ctx)
	if err != nil {
		d.log.Warn("list timed out tasks failed", "err", err)
		return
	}
	for _, t := range tasks {
		if d.token() == 0 {
			return
		}
		d.log.Warn("task timeout detected",
			"execution_id", t.ExecutionID, "instance_id", t.InstanceID, "node", t.NodeName,
			"timeout_seconds", t.TimeoutSeconds, "status", t.Status)
		d.hooks.FailActiveTask(ctx, t, store.TaskTimeout, "task timeout exceeded")
	}
}

func (d *Detector) fenced(reason string) {
	if d.metrics != nil {
		d.metrics.DBWriteRejected.Inc()
	}
	d.log.Warn("fenced by newer master, stepping down", "reason", reason)
	if d.onFenced != nil {
		d.onFenced(reason)
	}
}
