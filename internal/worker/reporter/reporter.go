// Package reporter 是 Worker 侧的任务状态上报封装：把 runner.Result 转换成
// pb.ReportTaskRequest，并通过 rpc.Reporter 以 at-least-once 语义重试直到被 Active Master 结算。
package reporter

import (
	"context"
	"log/slog"
	"time"

	"miniflow/internal/rpc"
	"miniflow/internal/rpc/pb"
	"miniflow/internal/worker/runner"
)

// Reporter 封装任务状态上报。
type Reporter struct {
	rpc      *rpc.Reporter
	workerID string
	log      *slog.Logger
}

// New 用共享的 rpc.Reporter 构造上报器。
func New(r *rpc.Reporter, workerID string, log *slog.Logger) *Reporter {
	if log == nil {
		log = slog.Default()
	}
	return &Reporter{rpc: r, workerID: workerID, log: log.With("module", "reporter")}
}

// ReportRunning 上报任务开始执行（Master 会 CAS DISPATCHED -> RUNNING）。
// 返回 nil 表示 ctx 取消（未收到答复）；返回非 nil 时调用方应检查 Accepted。
func (r *Reporter) ReportRunning(ctx context.Context, task runner.Task) *pb.ReportTaskResponse {
	req := &pb.ReportTaskRequest{
		ExecutionId:     task.ExecutionID,
		WorkerId:        r.workerID,
		Status:          "RUNNING",
		StartedAtUnixMs: time.Now().UnixMilli(),
	}
	return r.rpc.Report(ctx, req)
}

// ReportResult 上报任务最终结果（SUCCESS / FAILED / TIMEOUT），附带日志尾部。
func (r *Reporter) ReportResult(ctx context.Context, res *runner.Result) *pb.ReportTaskResponse {
	req := &pb.ReportTaskRequest{
		ExecutionId:      res.ExecutionID,
		WorkerId:         r.workerID,
		Status:           res.Status,
		Message:          res.Message,
		Logs:             res.Logs,
		ExitCode:         int32(res.ExitCode),
		StartedAtUnixMs:  res.StartedAt.UnixMilli(),
		FinishedAtUnixMs: res.FinishedAt.UnixMilli(),
	}
	return r.rpc.Report(ctx, req)
}

// ReportDuplicateSuccess 用于“重复下发但 PG 中任务已 SUCCESS”的场景：补发一次成功上报让 Master 幂等确认。
func (r *Reporter) ReportDuplicateSuccess(ctx context.Context, execID string) *pb.ReportTaskResponse {
	req := &pb.ReportTaskRequest{
		ExecutionId: execID,
		WorkerId:    r.workerID,
		Status:      "SUCCESS",
		Message:     "duplicate execution skipped: task already SUCCESS in postgres (idempotency key hit)",
		Logs:        "[worker] duplicate execution_id detected via redis idempotency key + postgres status; skipped re-execution.\n",
	}
	return r.rpc.Report(ctx, req)
}

// Close 关闭底层连接。
func (r *Reporter) Close() { r.rpc.Close() }
