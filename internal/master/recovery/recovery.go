// Package recovery 实现 Recovery Manager：Master 当选（或重启）后从 PostgreSQL 重建内存调度状态，
// 以及任期内的周期性对账（Reconcile），保证“事件丢失/进程崩溃”后系统仍能收敛。
//
// 恢复逻辑（全部幂等）：
//  1. 卡在 FAILED/TIMEOUT 但仍有重试预算的任务 → 重置 PENDING 并重新入队（修复中断的重试流转）；
//  2. 扫描 RUNNING 实例中所有 PENDING 任务，结合 dag_edge 重算入度：
//     父任务全部 SUCCESS（入度为 0）→ 推入调度队列；
//  3. 所有任务都已 SUCCESS 但实例仍 RUNNING → 收尾为 SUCCESS；
//  4. 存在重试耗尽的 FAILED/TIMEOUT 任务但实例仍 RUNNING → 判 FAILED 并级联取消其余任务。
//
// DISPATCHED/RUNNING 的任务不在这里重置，统一交给 Failure Detector 按 timeout_seconds 超时处理。
package recovery

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"miniflow/internal/metrics"
	"miniflow/internal/store"
)

// Hooks 是恢复管理器对调度核心的回调。
type Hooks interface {
	Enqueue(ctx context.Context, task *store.TaskExecution) bool
	FailInstance(ctx context.Context, instanceID int64) error
}

// Manager 是恢复/对账管理器。
type Manager struct {
	store   *store.Store
	metrics *metrics.MasterMetrics
	log     *slog.Logger
	token   func() int64
	hooks   Hooks
}

// New 创建恢复管理器。
func New(st *store.Store, m *metrics.MasterMetrics, log *slog.Logger, token func() int64, hooks Hooks) *Manager {
	if log == nil {
		log = slog.Default()
	}
	return &Manager{
		store:   st,
		metrics: m,
		log:     log.With("module", "recovery"),
		token:   token,
		hooks:   hooks,
	}
}

// Run 执行一轮恢复/对账。返回统计信息；被 Fence 时返回 store.ErrFenced。
func (m *Manager) Run(ctx context.Context) (store.RecoveryStats, error) {
	var stats store.RecoveryStats
	if m.token() == 0 {
		return stats, store.ErrFenced
	}

	// 1. 修复中断的重试：FAILED/TIMEOUT 且 retry_count < retry_limit
	retryable, err := m.store.ListRetryableTerminalTasks(ctx)
	if err != nil {
		return stats, err
	}
	for _, t := range retryable {
		res, err := m.store.RetryResetToPending(ctx, t.ExecutionID, m.token(), []string{t.Status})
		if err != nil {
			return stats, err
		}
		if res.Fenced() {
			return stats, store.ErrFenced
		}
		if res.Applied() {
			stats.RetriesRescued++
			if m.metrics != nil {
				m.metrics.TaskRetryTotal.Inc()
			}
			if updated, err := m.store.GetTaskByExecID(ctx, t.ExecutionID); err == nil && updated.Status == store.TaskPending {
				m.hooks.Enqueue(ctx, updated)
			}
		}
	}

	// 2. 重建队列：RUNNING 实例中入度为 0 的 PENDING 任务
	ready, err := m.store.ListReadyPending(ctx)
	if err != nil {
		return stats, err
	}
	for _, t := range ready {
		if m.hooks.Enqueue(ctx, t) {
			stats.ReadyEnqueued++
		}
	}

	// 3. 收尾“所有任务已 SUCCESS 但实例还 RUNNING”的实例
	doneIDs, err := m.store.FinalizeAllSuccessInstances(ctx, m.token())
	if errors.Is(err, store.ErrFenced) {
		return stats, store.ErrFenced
	}
	if err != nil {
		return stats, err
	}
	stats.InstancesDone = len(doneIDs)

	// 4. 修复“已有重试耗尽失败任务但实例还 RUNNING”的实例
	failedIDs, err := m.store.ListRunningWithTerminalFailure(ctx)
	if err != nil {
		return stats, err
	}
	for _, id := range failedIDs {
		if err := m.hooks.FailInstance(ctx, id); err != nil {
			if errors.Is(err, store.ErrFenced) {
				return stats, store.ErrFenced
			}
			m.log.Warn("repair failed instance error", "instance_id", id, "err", err)
			continue
		}
		stats.InstancesFailed++
	}

	if stats.ReadyEnqueued > 0 || stats.RetriesRescued > 0 || stats.InstancesDone > 0 || stats.InstancesFailed > 0 {
		m.log.Info("recovery pass finished",
			"ready_enqueued", stats.ReadyEnqueued, "retries_rescued", stats.RetriesRescued,
			"instances_done", stats.InstancesDone, "instances_failed", stats.InstancesFailed)
	}
	return stats, nil
}

// ReconcileLoop 周期性执行对账（默认 10s），作为事件驱动链路的兜底。
func (m *Manager) ReconcileLoop(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if m.token() == 0 {
				continue
			}
			if _, err := m.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				if errors.Is(err, store.ErrFenced) {
					return
				}
				m.log.Warn("reconcile pass error", "err", err)
			}
		}
	}
}
