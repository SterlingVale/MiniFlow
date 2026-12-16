package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// UpsertWorkerHeartbeat 由 Worker 直接写入注册表（心跳通道，PG 兜底）。
// 注意：这不是 Master 的写路径，不需要 fencing_token；Redis 丢失时 Failure Detector
// 会用 worker_registry.last_heartbeat 判定节点存活。
func (s *Store) UpsertWorkerHeartbeat(ctx context.Context, hb WorkerHeartbeat) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO worker_registry (worker_id, host, addr, last_heartbeat, active_tasks, max_concurrency, status)
		VALUES ($1, $2, $3, NOW(), $4, $5, 'ALIVE')
		ON CONFLICT (worker_id) DO UPDATE
		SET host = EXCLUDED.host, addr = EXCLUDED.addr, last_heartbeat = NOW(),
		    active_tasks = EXCLUDED.active_tasks, max_concurrency = EXCLUDED.max_concurrency,
		    status = 'ALIVE'`,
		hb.WorkerID, hb.Host, hb.Addr, hb.ActiveTasks, hb.MaxConcurrency)
	if err != nil {
		return fmt.Errorf("upsert worker heartbeat: %w", err)
	}
	return nil
}

// MarkWorkerOffline 在 Worker 优雅退出时立即把它标记为 DEAD，Master 下一轮扫描即可漂移任务。
func (s *Store) MarkWorkerOffline(ctx context.Context, workerID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE worker_registry
		SET status = 'DEAD', last_heartbeat = NOW() - INTERVAL '1 day', active_tasks = 0
		WHERE worker_id = $1`, workerID)
	return err
}

const workerCols = `worker_id, COALESCE(host, ''), addr, last_heartbeat, active_tasks, max_concurrency, status, fencing_token, registered_at`

func scanWorker(row scanner) (*Worker, error) {
	w := &Worker{}
	if err := row.Scan(&w.WorkerID, &w.Host, &w.Addr, &w.LastHeartbeat, &w.ActiveTasks,
		&w.MaxConcurrency, &w.Status, &w.FencingToken, &w.RegisteredAt); err != nil {
		return nil, err
	}
	return w, nil
}

// ListWorkers 列出所有已注册 Worker。
func (s *Store) ListWorkers(ctx context.Context) ([]Worker, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+workerCols+` FROM worker_registry ORDER BY worker_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Worker, 0)
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *w)
	}
	return out, rows.Err()
}

// GetWorker 查询单个 Worker。
func (s *Store) GetWorker(ctx context.Context, workerID string) (*Worker, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+workerCols+` FROM worker_registry WHERE worker_id = $1`, workerID)
	w, err := scanWorker(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return w, err
}

// GetWorkerAddr 返回 Worker 注册的 gRPC 地址。
func (s *Store) GetWorkerAddr(ctx context.Context, workerID string) (string, error) {
	var addr *string
	err := s.pool.QueryRow(ctx, `SELECT addr FROM worker_registry WHERE worker_id = $1`, workerID).Scan(&addr)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	if addr == nil {
		return "", nil
	}
	return *addr, nil
}

// MarkWorkerDead 把心跳超时的 Worker 从 ALIVE CAS 为 DEAD。
// Master 写路径：带 fencing_token <= $2 与 epoch 守卫；失败时检查 epoch 是否已过期。
func (s *Store) MarkWorkerDead(ctx context.Context, workerID string, token int64, staleBefore time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE worker_registry
		SET status = 'DEAD', fencing_token = $2, active_tasks = 0
		WHERE worker_id = $1 AND status = 'ALIVE' AND last_heartbeat < $3 AND fencing_token <= $2
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)`,
		workerID, token, staleBefore)
	if err != nil {
		return false, fmt.Errorf("mark worker dead: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return true, nil
	}
	return false, s.checkEpoch(ctx, token)
}

// ListActiveTasksByWorker 列出某 Worker 上 DISPATCHED/RUNNING 的任务（节点故障漂移用）。
func (s *Store) ListActiveTasksByWorker(ctx context.Context, workerID string) ([]*TaskExecution, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskCols+`
		FROM task_execution t
		WHERE t.worker_id = $1 AND t.status IN ('DISPATCHED', 'RUNNING')
		ORDER BY t.id`, workerID)
	return collectTasks(rows, err)
}

// ListOrphanActiveTasks 找出处于 DISPATCHED/RUNNING、但所属 Worker 已不在 ALIVE 注册表中的任务。
// 覆盖：Worker 优雅退出主动标 DEAD、注册记录丢失、标记 DEAD 后进程崩溃等场景。
func (s *Store) ListOrphanActiveTasks(ctx context.Context) ([]*TaskExecution, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskCols+`
		FROM task_execution t
		LEFT JOIN worker_registry w ON w.worker_id = t.worker_id
		WHERE t.status IN ('DISPATCHED', 'RUNNING')
		  AND (w.worker_id IS NULL OR w.status <> 'ALIVE')
		ORDER BY t.id`)
	return collectTasks(rows, err)
}

// ListTimedOutTasks 找出任务级超时的活跃任务。
//
// 关键：只看任务自己的 timeout_seconds（RUNNING 用 started_at，DISPATCHED 用 dispatched_at），
// 与 Worker 心跳完全无关 —— 长任务只要 timeout 设置合理就不会被心跳误杀。
func (s *Store) ListTimedOutTasks(ctx context.Context) ([]*TaskExecution, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskCols+`
		FROM task_execution t
		WHERE t.status IN ('DISPATCHED', 'RUNNING')
		  AND COALESCE(t.started_at, t.dispatched_at, t.updated_at)
		      + make_interval(secs => t.timeout_seconds) < NOW()
		ORDER BY t.id`)
	return collectTasks(rows, err)
}
