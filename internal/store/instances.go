package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// CreateInstance 在一个事务里创建任务实例、DAG 边和全部 PENDING 任务快照。
//
// 三条 INSERT 都带同一个 Fencing 守卫（leader_epoch.fencing_token <= token）：
// 若 token 已过期，任一语句影响 0 行 → 回滚并返回 ErrFenced。
// 这样老 Master 即使被网络分区，也无法“凭空”创建一个新实例。
func (s *Store) CreateInstance(ctx context.Context, p CreateInstanceParams) (*CreatedInstance, error) {
	if len(p.Nodes) == 0 {
		return nil, errors.New("create instance: no nodes")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin instance tx: %w", err)
	}
	defer tx.Rollback(ctx)

	var instanceID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO job_instance (job_id, trigger_type, status, fencing_token, started_at)
		SELECT $1, $2, 'RUNNING', $3, NOW()
		WHERE EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $3)
		RETURNING id`, p.JobID, p.TriggerType, p.Token).Scan(&instanceID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrFenced
	}
	if err != nil {
		return nil, fmt.Errorf("insert instance: %w", err)
	}

	if len(p.Edges) > 0 {
		froms := make([]string, len(p.Edges))
		tos := make([]string, len(p.Edges))
		for i, e := range p.Edges {
			froms[i] = e.From
			tos[i] = e.To
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO dag_edge (instance_id, from_node, to_node)
			SELECT $1, x.f, x.t
			FROM unnest($2::text[], $3::text[]) AS x(f, t)
			WHERE EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $4)`,
			instanceID, froms, tos, p.Token)
		if err != nil {
			return nil, fmt.Errorf("insert edges: %w", err)
		}
		if tag.RowsAffected() != int64(len(p.Edges)) {
			return nil, ErrFenced
		}
	}

	names := make([]string, len(p.Nodes))
	execIDs := make([]string, len(p.Nodes))
	commands := make([]string, len(p.Nodes))
	argsJSON := make([]string, len(p.Nodes))
	timeouts := make([]int32, len(p.Nodes))
	retryLimits := make([]int32, len(p.Nodes))
	tasks := make([]*TaskExecution, 0, len(p.Nodes))
	for i, n := range p.Nodes {
		names[i] = n.Name
		execIDs[i] = n.ExecutionID.String()
		commands[i] = n.Command
		args := n.Args
		if args == nil {
			args = []string{}
		}
		raw, err := json.Marshal(args)
		if err != nil {
			return nil, fmt.Errorf("marshal args: %w", err)
		}
		argsJSON[i] = string(raw)
		timeouts[i] = int32(n.TimeoutSeconds)
		retryLimits[i] = int32(n.RetryLimit)
		tasks = append(tasks, &TaskExecution{
			InstanceID:     instanceID,
			NodeName:       n.Name,
			ExecutionID:    n.ExecutionID,
			Status:         TaskPending,
			RetryLimit:     n.RetryLimit,
			TimeoutSeconds: n.TimeoutSeconds,
			Command:        n.Command,
			Args:           args,
		})
	}

	tag, err := tx.Exec(ctx, `
		INSERT INTO task_execution
		    (instance_id, node_name, execution_id, status, retry_count, retry_limit,
		     fencing_token, version, timeout_seconds, command, args, updated_at)
		SELECT $1, n.name, n.exec_id::uuid, 'PENDING', 0, n.retry_limit,
		       $2, 0, n.timeout_seconds, n.command, n.args::jsonb, NOW()
		FROM unnest($3::text[], $4::text[], $5::text[], $6::text[], $7::int[], $8::int[])
		     AS n(name, exec_id, command, args, timeout_seconds, retry_limit)
		WHERE EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)`,
		instanceID, p.Token, names, execIDs, commands, argsJSON, timeouts, retryLimits)
	if err != nil {
		return nil, fmt.Errorf("insert tasks: %w", err)
	}
	if tag.RowsAffected() != int64(len(p.Nodes)) {
		return nil, ErrFenced
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit instance tx: %w", err)
	}
	return &CreatedInstance{InstanceID: instanceID, Tasks: tasks}, nil
}

// FinalizeInstanceSuccess 尝试把实例 CAS 为 SUCCESS。
// 只有当实例仍 RUNNING 且所有任务都 SUCCESS 时才会生效（用 SQL 原子判定，天然幂等）。
func (s *Store) FinalizeInstanceSuccess(ctx context.Context, instanceID int64, token int64) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE job_instance i
		SET status = 'SUCCESS', fencing_token = $2, finished_at = NOW()
		WHERE i.id = $1 AND i.status = 'RUNNING' AND i.fencing_token <= $2
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)
		  AND EXISTS (SELECT 1 FROM task_execution t WHERE t.instance_id = i.id)
		  AND NOT EXISTS (SELECT 1 FROM task_execution t WHERE t.instance_id = i.id AND t.status <> 'SUCCESS')`,
		instanceID, token)
	if err != nil {
		return false, fmt.Errorf("finalize instance success: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return true, nil
	}
	return false, s.checkEpoch(ctx, token)
}

// FinalizeInstanceFailed 尝试把实例 CAS 为 FAILED（RUNNING -> FAILED）。
func (s *Store) FinalizeInstanceFailed(ctx context.Context, instanceID int64, token int64) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE job_instance
		SET status = 'FAILED', fencing_token = $2, finished_at = NOW()
		WHERE id = $1 AND status = 'RUNNING' AND fencing_token <= $2
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $2)`,
		instanceID, token)
	if err != nil {
		return false, fmt.Errorf("finalize instance failed: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return true, nil
	}
	return false, s.checkEpoch(ctx, token)
}

// FinalizeAllSuccessInstances 批量收尾“所有任务都已 SUCCESS 但实例仍 RUNNING”的实例（恢复/对账用）。
func (s *Store) FinalizeAllSuccessInstances(ctx context.Context, token int64) ([]int64, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE job_instance i
		SET status = 'SUCCESS', fencing_token = $1, finished_at = NOW()
		WHERE i.status = 'RUNNING' AND i.fencing_token <= $1
		  AND EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id = 1 AND e.fencing_token <= $1)
		  AND EXISTS (SELECT 1 FROM task_execution t WHERE t.instance_id = i.id)
		  AND NOT EXISTS (SELECT 1 FROM task_execution t WHERE t.instance_id = i.id AND t.status <> 'SUCCESS')
		RETURNING i.id`, token)
	if err != nil {
		return nil, fmt.Errorf("finalize all success: %w", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ListRunningWithTerminalFailure 找出“仍有 RUNNING 实例，但其中已有重试耗尽的 FAILED/TIMEOUT 任务”的实例。
func (s *Store) ListRunningWithTerminalFailure(ctx context.Context) ([]int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT t.instance_id
		FROM task_execution t
		JOIN job_instance i ON i.id = t.instance_id
		WHERE i.status = 'RUNNING' AND t.status IN ('FAILED', 'TIMEOUT') AND t.retry_count >= t.retry_limit
		ORDER BY t.instance_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ---------------------------------------------------------------------------
// 查询（Console 读路径）
// ---------------------------------------------------------------------------

// GetInstance 查询单个实例。
func (s *Store) GetInstance(ctx context.Context, id int64) (*JobInstance, error) {
	inst := &JobInstance{}
	err := s.pool.QueryRow(ctx, `
		SELECT i.id, i.job_id, j.name, i.trigger_type, i.status, i.fencing_token,
		       i.started_at, i.finished_at, i.created_at
		FROM job_instance i JOIN job_def j ON j.id = i.job_id
		WHERE i.id = $1`, id).Scan(&inst.ID, &inst.JobID, &inst.JobName, &inst.TriggerType, &inst.Status,
		&inst.FencingToken, &inst.StartedAt, &inst.FinishedAt, &inst.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return inst, nil
}

// ListInstances 按条件分页查询实例及任务状态计数。
func (s *Store) ListInstances(ctx context.Context, jobID int64, status string, limit, offset int) ([]InstanceSummary, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT i.id, i.job_id, j.name, i.trigger_type, i.status, i.fencing_token,
		       i.started_at, i.finished_at, i.created_at,
		       COUNT(t.id) AS total,
		       COUNT(t.id) FILTER (WHERE t.status = 'SUCCESS') AS success,
		       COUNT(t.id) FILTER (WHERE t.status IN ('FAILED', 'TIMEOUT')) AS failed,
		       COUNT(t.id) FILTER (WHERE t.status IN ('DISPATCHED', 'RUNNING')) AS active,
		       COUNT(t.id) FILTER (WHERE t.status = 'PENDING') AS pending
		FROM job_instance i
		JOIN job_def j ON j.id = i.job_id
		LEFT JOIN task_execution t ON t.instance_id = i.id
		WHERE ($1::bigint = 0 OR i.job_id = $1)
		  AND ($2::text = '' OR i.status = $2)
		GROUP BY i.id, j.name
		ORDER BY i.id DESC
		LIMIT $3 OFFSET $4`, jobID, status, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]InstanceSummary, 0)
	for rows.Next() {
		var s InstanceSummary
		if err := rows.Scan(&s.ID, &s.JobID, &s.JobName, &s.TriggerType, &s.Status, &s.FencingToken,
			&s.StartedAt, &s.FinishedAt, &s.CreatedAt,
			&s.TaskTotal, &s.TaskSuccess, &s.TaskFailed, &s.TaskActive, &s.TaskPending); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ListEdges 查询实例的 DAG 边。
func (s *Store) ListEdges(ctx context.Context, instanceID int64) ([]Edge, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT from_node, to_node FROM dag_edge WHERE instance_id = $1 ORDER BY id`, instanceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Edge, 0)
	for rows.Next() {
		var e Edge
		if err := rows.Scan(&e.FromNode, &e.ToNode); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// OverviewStats 是控制台概览页的统计数据。
type OverviewStats struct {
	JobsTotal        int `json:"jobs_total"`
	JobsEnabled      int `json:"jobs_enabled"`
	InstancesTotal   int `json:"instances_total"`
	InstancesRunning int `json:"instances_running"`
	WorkersAlive     int `json:"workers_alive"`
	WorkersTotal     int `json:"workers_total"`
	TasksPending     int `json:"tasks_pending"`
	TasksRunning     int `json:"tasks_running"`
	TasksSuccess     int `json:"tasks_success"`
	TasksFailed      int `json:"tasks_failed"`
}

// GetOverview 汇总控制台概览数据。
func (s *Store) GetOverview(ctx context.Context) (OverviewStats, error) {
	var st OverviewStats
	err := s.pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM job_def),
		(SELECT COUNT(*) FROM job_def WHERE enabled),
		(SELECT COUNT(*) FROM job_instance),
		(SELECT COUNT(*) FROM job_instance WHERE status = 'RUNNING'),
		(SELECT COUNT(*) FROM worker_registry WHERE status = 'ALIVE'),
		(SELECT COUNT(*) FROM worker_registry),
		(SELECT COUNT(*) FROM task_execution WHERE status IN ('PENDING', 'DISPATCHED')),
		(SELECT COUNT(*) FROM task_execution WHERE status = 'RUNNING'),
		(SELECT COUNT(*) FROM task_execution WHERE status = 'SUCCESS'),
		(SELECT COUNT(*) FROM task_execution WHERE status IN ('FAILED', 'TIMEOUT'))`).
		Scan(&st.JobsTotal, &st.JobsEnabled, &st.InstancesTotal, &st.InstancesRunning,
			&st.WorkersAlive, &st.WorkersTotal,
			&st.TasksPending, &st.TasksRunning, &st.TasksSuccess, &st.TasksFailed)
	return st, err
}
