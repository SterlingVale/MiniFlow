package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// taskCols 是所有任务查询的统一列清单（execution_id 以 text 返回，扫描后解析为 uuid）。
const taskCols = `t.id, t.instance_id, t.node_name, t.execution_id::text, t.worker_id, t.status,
	t.retry_count, t.retry_limit, t.fencing_token, t.version, t.timeout_seconds,
	t.command, t.args, t.dispatched_at, t.started_at, t.finished_at, t.updated_at`

type scanner interface {
	Scan(dest ...any) error
}

func scanTask(row scanner) (*TaskExecution, error) {
	t := &TaskExecution{}
	var execText string
	err := row.Scan(&t.ID, &t.InstanceID, &t.NodeName, &execText, &t.WorkerID, &t.Status,
		&t.RetryCount, &t.RetryLimit, &t.FencingToken, &t.Version, &t.TimeoutSeconds,
		&t.Command, &t.Args, &t.DispatchedAt, &t.StartedAt, &t.FinishedAt, &t.UpdatedAt)
	if err != nil {
		return nil, err
	}
	t.ExecutionID, err = uuid.Parse(execText)
	if err != nil {
		return nil, fmt.Errorf("parse execution_id %q: %w", execText, err)
	}
	if t.Args == nil {
		t.Args = []string{}
	}
	return t, nil
}

func collectTasks(rows pgx.Rows, err error) ([]*TaskExecution, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*TaskExecution
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------------------
// 任务级 CAS 状态迁移（全部带 fencing_token <= $token 与 leader_epoch 守卫）
// ---------------------------------------------------------------------------

// MarkDispatched 执行 PENDING -> DISPATCHED。
//
// CAS:
//
//	UPDATE ... SET status='DISPATCHED', fencing_token=$2
//	WHERE execution_id=$1 AND status='PENDING' AND fencing_token <= $2 AND epoch.fencing_token <= $2
func (s *Store) MarkDispatched(ctx context.Context, execID uuid.UUID, workerID string, token int64) (TransitionResult, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE task_execution
		SET status = 'DISPATCHED', worker_id = $3, fencing_token = $2, version = version + 1,
		    dispatched_at = NOW(), updated_at = NOW()
		WHERE execution_id = $1::uuid AND status = 'PENDING' AND fencing_token <= $2
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)`,
		execID.String(), token, workerID)
	if err != nil {
		return TransitionResult{}, fmt.Errorf("mark dispatched: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return TransitionResult{Outcome: OutcomeApplied}, nil
	}
	return s.classifyTask(ctx, s.pool, execID.String(), token)
}

// MarkRunning 执行 DISPATCHED -> RUNNING（Worker 接收任务后上报）。
func (s *Store) MarkRunning(ctx context.Context, execID uuid.UUID, workerID string, token int64) (TransitionResult, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE task_execution
		SET status = 'RUNNING', worker_id = COALESCE(NULLIF($3, ''), worker_id), fencing_token = $2,
		    version = version + 1, started_at = COALESCE(started_at, NOW()), updated_at = NOW()
		WHERE execution_id = $1::uuid AND status = 'DISPATCHED' AND fencing_token <= $2
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)`,
		execID.String(), token, workerID)
	if err != nil {
		return TransitionResult{}, fmt.Errorf("mark running: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return TransitionResult{Outcome: OutcomeApplied}, nil
	}
	return s.classifyTask(ctx, s.pool, execID.String(), token)
}

// MarkTerminal 把任务从 expected 状态之一 CAS 到终态（SUCCESS/FAILED/TIMEOUT）。
func (s *Store) MarkTerminal(ctx context.Context, execID uuid.UUID, token int64, expected []string, newStatus string) (TransitionResult, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE task_execution
		SET status = $3, fencing_token = $2, version = version + 1, finished_at = NOW(), updated_at = NOW()
		WHERE execution_id = $1::uuid AND status = ANY($4::text[]) AND fencing_token <= $2
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)`,
		execID.String(), token, newStatus, expected)
	if err != nil {
		return TransitionResult{}, fmt.Errorf("mark terminal: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return TransitionResult{Outcome: OutcomeApplied}, nil
	}
	return s.classifyTask(ctx, s.pool, execID.String(), token)
}

// RetryResetToPending 尝试把任务从 from 状态之一重置为 PENDING 并 retry_count+1。
//
// 重试预算在 SQL 中原子判定：只有 retry_count < retry_limit 才会生效。
// 返回 OutcomeConflict 且 CurrentStatus 仍为 FAILED/TIMEOUT 时，表示重试预算耗尽 → 终态失败。
func (s *Store) RetryResetToPending(ctx context.Context, execID uuid.UUID, token int64, from []string) (TransitionResult, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE task_execution
		SET status = 'PENDING', fencing_token = $2, version = version + 1,
		    retry_count = retry_count + 1, worker_id = NULL, started_at = NULL,
		    dispatched_at = NULL, finished_at = NULL, updated_at = NOW()
		WHERE execution_id = $1::uuid AND status = ANY($3::text[]) AND fencing_token <= $2
		  AND retry_count < retry_limit
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)`,
		execID.String(), token, from)
	if err != nil {
		return TransitionResult{}, fmt.Errorf("retry reset: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return TransitionResult{Outcome: OutcomeApplied}, nil
	}
	return s.classifyTask(ctx, s.pool, execID.String(), token)
}

// GetTaskByExecID 按 execution_id 查询任务。
func (s *Store) GetTaskByExecID(ctx context.Context, execID uuid.UUID) (*TaskExecution, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+taskCols+` FROM task_execution t WHERE t.execution_id = $1::uuid`, execID.String())
	t, err := scanTask(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return t, err
}

// ListTasksByInstance 列出实例下所有任务（按 id 排序，即创建顺序）。
func (s *Store) ListTasksByInstance(ctx context.Context, instanceID int64) ([]*TaskExecution, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+taskCols+` FROM task_execution t WHERE t.instance_id = $1 ORDER BY t.id`, instanceID)
	return collectTasks(rows, err)
}

// ListReadyPending 扫描所有可立即调度的 PENDING 任务（恢复队列 / 对账用）。
//
// 入度从 DB 推导：一个 PENDING 任务可调度 ⇔ 它在 dag_edge 中的所有父节点都已经 SUCCESS。
func (s *Store) ListReadyPending(ctx context.Context) ([]*TaskExecution, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskCols+`
		FROM task_execution t
		JOIN job_instance i ON i.id = t.instance_id
		WHERE i.status = 'RUNNING' AND t.status = 'PENDING'
		  AND NOT EXISTS (
		    SELECT 1 FROM dag_edge e
		    JOIN task_execution p ON p.instance_id = e.instance_id AND p.node_name = e.from_node
		    WHERE e.instance_id = t.instance_id AND e.to_node = t.node_name AND p.status <> 'SUCCESS'
		  )
		ORDER BY t.id`)
	return collectTasks(rows, err)
}

// ListReadyChildren 在某节点 SUCCESS 后，找出因此变为“入度为 0”的直接子节点。
func (s *Store) ListReadyChildren(ctx context.Context, instanceID int64, fromNode string) ([]*TaskExecution, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskCols+`
		FROM dag_edge e
		JOIN task_execution t ON t.instance_id = e.instance_id AND t.node_name = e.to_node
		WHERE e.instance_id = $1 AND e.from_node = $2 AND t.status = 'PENDING'
		  AND NOT EXISTS (
		    SELECT 1 FROM dag_edge e2
		    JOIN task_execution p ON p.instance_id = e2.instance_id AND p.node_name = e2.from_node
		    WHERE e2.instance_id = t.instance_id AND e2.to_node = t.node_name AND p.status <> 'SUCCESS'
		  )
		ORDER BY t.id`, instanceID, fromNode)
	return collectTasks(rows, err)
}

// ListRetryableTerminalTasks 找出卡在 FAILED/TIMEOUT 但仍有重试预算的任务（恢复中断的重试流转）。
func (s *Store) ListRetryableTerminalTasks(ctx context.Context) ([]*TaskExecution, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskCols+`
		FROM task_execution t
		JOIN job_instance i ON i.id = t.instance_id
		WHERE i.status = 'RUNNING' AND t.status IN ('FAILED', 'TIMEOUT') AND t.retry_count < t.retry_limit
		ORDER BY t.id`)
	return collectTasks(rows, err)
}

// ListCancellableTasks 返回实例下所有非终态任务（实例失败级联取消前查询）。
func (s *Store) ListCancellableTasks(ctx context.Context, instanceID int64) ([]*TaskExecution, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+taskCols+`
		FROM task_execution t
		WHERE t.instance_id = $1 AND t.status IN ('PENDING', 'DISPATCHED', 'RUNNING')
		ORDER BY t.id`, instanceID)
	return collectTasks(rows, err)
}

// CancelTasksForInstance 在实例被判定失败后，把剩余 PENDING/DISPATCHED/RUNNING 任务
// 全部 CAS 为 CANCELLED，返回被取消任务列表（调用方据此向 Worker 发送 Cancel RPC）。
func (s *Store) CancelTasksForInstance(ctx context.Context, instanceID int64, token int64) ([]CancelledTask, TransitionResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, TransitionResult{}, fmt.Errorf("begin cancel tx: %w", err)
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT execution_id::text, worker_id, status
		FROM task_execution
		WHERE instance_id = $1 AND status IN ('PENDING', 'DISPATCHED', 'RUNNING')
		ORDER BY id
		FOR UPDATE`, instanceID)
	if err != nil {
		return nil, TransitionResult{}, fmt.Errorf("select cancellable: %w", err)
	}
	var cancelled []CancelledTask
	for rows.Next() {
		var execText string
		var workerID *string
		var status string
		if err := rows.Scan(&execText, &workerID, &status); err != nil {
			rows.Close()
			return nil, TransitionResult{}, err
		}
		id, err := uuid.Parse(execText)
		if err != nil {
			rows.Close()
			return nil, TransitionResult{}, err
		}
		cancelled = append(cancelled, CancelledTask{ExecutionID: id, WorkerID: workerID, PrevStatus: status})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, TransitionResult{}, err
	}
	if len(cancelled) == 0 {
		return nil, TransitionResult{Outcome: OutcomeApplied}, tx.Commit(ctx)
	}

	tag, err := tx.Exec(ctx, `
		UPDATE task_execution
		SET status = 'CANCELLED', fencing_token = $2, version = version + 1,
		    finished_at = NOW(), updated_at = NOW()
		WHERE instance_id = $1 AND status IN ('PENDING', 'DISPATCHED', 'RUNNING') AND fencing_token <= $2
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)`,
		instanceID, token)
	if err != nil {
		return nil, TransitionResult{}, fmt.Errorf("cancel tasks: %w", err)
	}
	if tag.RowsAffected() == 0 {
		epoch, err := s.currentEpoch(ctx, tx)
		if err != nil {
			return nil, TransitionResult{}, err
		}
		if epoch > token {
			return nil, TransitionResult{Outcome: OutcomeFenced}, nil
		}
		return nil, TransitionResult{Outcome: OutcomeConflict}, nil
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, TransitionResult{}, fmt.Errorf("commit cancel tx: %w", err)
	}
	return cancelled, TransitionResult{Outcome: OutcomeApplied}, nil
}

// InsertTaskLog 追加任务日志（append-only，无需 fencing）。
func (s *Store) InsertTaskLog(ctx context.Context, execID uuid.UUID, content string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO task_log (execution_id, content) VALUES ($1::uuid, $2)`, execID.String(), content)
	if err != nil {
		return fmt.Errorf("insert task log: %w", err)
	}
	return nil
}

// ListTaskLogs 查询某个执行的全部日志。
func (s *Store) ListTaskLogs(ctx context.Context, execID uuid.UUID) ([]TaskLog, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, execution_id::text, COALESCE(content, ''), created_at
		FROM task_log WHERE execution_id = $1::uuid ORDER BY id`, execID.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]TaskLog, 0)
	for rows.Next() {
		var l TaskLog
		var execText string
		if err := rows.Scan(&l.ID, &execText, &l.Content, &l.CreatedAt); err != nil {
			return nil, err
		}
		l.ExecutionID, _ = uuid.Parse(execText)
		out = append(out, l)
	}
	return out, rows.Err()
}
