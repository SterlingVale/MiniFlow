package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrJobHasInstances 表示任务定义已有历史实例，不能物理删除（应改为禁用）。
var ErrJobHasInstances = errors.New("store: job has instances, disable it instead of deleting")

const jobCols = `id, name, cron_expr, dag_json, retry_limit, timeout_seconds, enabled, created_at, updated_at`

func scanJob(row scanner) (*JobDef, error) {
	j := &JobDef{}
	var raw []byte
	if err := row.Scan(&j.ID, &j.Name, &j.CronExpr, &raw, &j.RetryLimit, &j.TimeoutSeconds, &j.Enabled, &j.CreatedAt, &j.UpdatedAt); err != nil {
		return nil, err
	}
	j.DAGJSON = json.RawMessage(raw)
	return j, nil
}

func collectJobs(rows pgx.Rows, err error) ([]JobDef, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]JobDef, 0)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

// ListJobs 列出所有任务定义（新的在前）。
func (s *Store) ListJobs(ctx context.Context) ([]JobDef, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+jobCols+` FROM job_def ORDER BY id DESC`)
	return collectJobs(rows, err)
}

// ListEnabledCronJobs 列出启用了 cron_expr 的任务（Master 装载定时触发器用）。
func (s *Store) ListEnabledCronJobs(ctx context.Context) ([]JobDef, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+jobCols+` FROM job_def
		WHERE enabled = TRUE AND cron_expr IS NOT NULL AND cron_expr <> ''
		ORDER BY id`)
	return collectJobs(rows, err)
}

// GetJob 按 id 查询任务定义。
func (s *Store) GetJob(ctx context.Context, id int64) (*JobDef, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+jobCols+` FROM job_def WHERE id = $1`, id)
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return j, err
}

// CreateJob 新建任务定义。
func (s *Store) CreateJob(ctx context.Context, j *JobDef) (*JobDef, error) {
	row := s.pool.QueryRow(ctx, `
		INSERT INTO job_def (name, cron_expr, dag_json, retry_limit, timeout_seconds, enabled)
		VALUES ($1, $2, $3::jsonb, $4, $5, $6)
		RETURNING `+jobCols,
		j.Name, j.CronExpr, string(j.DAGJSON), j.RetryLimit, j.TimeoutSeconds, j.Enabled)
	created, err := scanJob(row)
	if err != nil {
		return nil, fmt.Errorf("create job: %w", err)
	}
	return created, nil
}

// UpdateJob 全量更新任务定义（只影响之后新触发的实例，运行中的实例使用自己的快照）。
func (s *Store) UpdateJob(ctx context.Context, j *JobDef) (*JobDef, error) {
	row := s.pool.QueryRow(ctx, `
		UPDATE job_def
		SET name = $2, cron_expr = $3, dag_json = $4::jsonb, retry_limit = $5,
		    timeout_seconds = $6, enabled = $7, updated_at = NOW()
		WHERE id = $1
		RETURNING `+jobCols,
		j.ID, j.Name, j.CronExpr, string(j.DAGJSON), j.RetryLimit, j.TimeoutSeconds, j.Enabled)
	updated, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("update job: %w", err)
	}
	return updated, nil
}

// DeleteJob 物理删除任务定义；若已有关联实例会返回 ErrJobHasInstances。
func (s *Store) DeleteJob(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM job_def WHERE id = $1`, id)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23503" { // foreign_key_violation
			return ErrJobHasInstances
		}
		return fmt.Errorf("delete job: %w", err)
	}
	return nil
}
