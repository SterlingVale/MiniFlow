package scheduler

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"

	"miniflow/internal/rpc/pb"
	"miniflow/internal/store"
)

// HandleReport 处理 Worker 上报的任务状态（RUNNING / SUCCESS / FAILED / TIMEOUT）。
//
// 所有状态流转都走 CAS：
//
//	UPDATE ... WHERE execution_id=$1 AND status=ANY($expected) AND fencing_token <= $token
//
// 并发冲突（Worker 上报成功 vs Master 超时标记 TIMEOUT vs 重试重置 PENDING）只有一个能胜出。
func (s *Scheduler) HandleReport(ctx context.Context, req *pb.ReportTaskRequest) *pb.ReportTaskResponse {
	execID, err := uuid.Parse(strings.TrimSpace(req.GetExecutionId()))
	if err != nil {
		return &pb.ReportTaskResponse{Accepted: false, Retryable: false, Reason: "invalid execution_id"}
	}
	token := s.hooks.Token()
	if token == 0 {
		return &pb.ReportTaskResponse{Accepted: false, Retryable: true, Reason: "not leader"}
	}
	status := strings.ToUpper(strings.TrimSpace(req.GetStatus()))
	workerID := req.GetWorkerId()

	switch status {
	case store.TaskRunning:
		res, err := s.store.MarkRunning(ctx, execID, workerID, token)
		if err != nil {
			s.log.Warn("mark running failed", "execution_id", execID, "err", err)
			return retryable("db error")
		}
		if res.Applied() {
			return accepted("running")
		}
		if res.Fenced() {
			s.fenced("report running rejected by fencing token")
			return retryable("fenced")
		}
		switch res.CurrentStatus {
		case store.TaskRunning:
			return accepted("already running")
		case store.TaskPending, store.TaskDispatched:
			// 任务已被回滚为 PENDING（之前的 dispatch RPC 超时）或状态异常：本次执行作废，Worker 应中止子进程。
			return &pb.ReportTaskResponse{Accepted: false, Retryable: false, Reason: "state conflict: " + res.CurrentStatus}
		default:
			// SUCCESS/FAILED/TIMEOUT/CANCELLED：已经是终态，Worker 无需继续
			return terminal("task already terminal: " + res.CurrentStatus)
		}

	case store.TaskSuccess:
		res, err := s.store.MarkTerminal(ctx, execID, token,
			[]string{store.TaskDispatched, store.TaskRunning}, store.TaskSuccess)
		if err != nil {
			s.log.Warn("mark success failed", "execution_id", execID, "err", err)
			return retryable("db error")
		}
		if res.Fenced() {
			s.fenced("report success rejected by fencing token")
			return retryable("fenced")
		}
		if res.Applied() {
			s.clearInflight(execID)
			s.appendLog(ctx, execID, req.GetLogs())
			if task, err := s.store.GetTaskByExecID(ctx, execID); err == nil {
				s.onTaskSuccess(ctx, task)
			}
			return accepted("success")
		}
		switch res.CurrentStatus {
		case store.TaskSuccess:
			return accepted("duplicate success") // 幂等：重复上报不覆盖终态
		case store.TaskPending:
			return &pb.ReportTaskResponse{Accepted: false, Retryable: false, Reason: "task was reset to pending"}
		default:
			return terminal("task already terminal: " + res.CurrentStatus)
		}

	case store.TaskFailed, store.TaskTimeout:
		res, err := s.store.MarkTerminal(ctx, execID, token,
			[]string{store.TaskDispatched, store.TaskRunning}, status)
		if err != nil {
			s.log.Warn("mark task failed failed", "execution_id", execID, "err", err)
			return retryable("db error")
		}
		if res.Fenced() {
			s.fenced("report failure rejected by fencing token")
			return retryable("fenced")
		}
		if res.Applied() {
			s.clearInflight(execID)
			s.appendLog(ctx, execID, req.GetLogs())
			reason := req.GetMessage()
			if reason == "" {
				reason = "worker reported " + status
			}
			s.handleTaskFailureAfterTerminal(ctx, execID, status, reason)
			return accepted("recorded " + status)
		}
		switch res.CurrentStatus {
		case status:
			// 同一失败终态的重复上报（可能上次在重试流转前崩溃）：幂等重跑重试/终态流程
			s.handleTaskFailureAfterTerminal(ctx, execID, status, "duplicate "+status+" report")
			return accepted("duplicate " + status)
		case store.TaskSuccess:
			return accepted("task already succeeded")
		case store.TaskPending:
			return &pb.ReportTaskResponse{Accepted: false, Retryable: false, Reason: "task was reset to pending"}
		default:
			return terminal("task already terminal: " + res.CurrentStatus)
		}
	}
	return &pb.ReportTaskResponse{Accepted: false, Retryable: false, Reason: "unknown status: " + status}
}

// FailActiveTask 由 Failure Detector 调用：把 DISPATCHED/RUNNING 任务 CAS 为 FAILED 或 TIMEOUT，
// 然后走统一的重试/终态流程。
func (s *Scheduler) FailActiveTask(ctx context.Context, task *store.TaskExecution, newStatus, reason string) {
	token := s.hooks.Token()
	if token == 0 {
		return
	}
	res, err := s.store.MarkTerminal(ctx, task.ExecutionID, token,
		[]string{store.TaskDispatched, store.TaskRunning}, newStatus)
	if err != nil {
		s.log.Warn("detector mark terminal failed", "execution_id", task.ExecutionID, "err", err)
		return
	}
	if res.Fenced() {
		s.clearInflight(task.ExecutionID)
		s.fenced("detector write rejected by fencing token")
		return
	}
	if !res.Applied() {
		// 并发中已被 Worker 上报 / 其它路径结算：放弃
		s.clearInflight(task.ExecutionID)
		return
	}
	s.clearInflight(task.ExecutionID)
	s.log.Warn("task marked by failure detector",
		"execution_id", task.ExecutionID, "instance_id", task.InstanceID, "node", task.NodeName,
		"status", newStatus, "reason", reason)
	// 任务超时：通知 Worker kill 对应子进程（gRPC Cancel），即使 Worker 稍后上报也会被 CAS 拒绝。
	if newStatus == store.TaskTimeout && task.WorkerID != nil {
		s.cancelOnWorker(*task.WorkerID, task.ExecutionID.String(), reason)
	}
	s.handleTaskFailureAfterTerminal(ctx, task.ExecutionID, newStatus, reason)
}

// HandleTerminalFailure 供恢复管理器在发现“实例中已有重试耗尽的失败任务”时调用（对账修复）。
func (s *Scheduler) HandleTerminalFailure(ctx context.Context, task *store.TaskExecution, reason string) {
	s.onTerminalFailure(ctx, task, reason)
}

// handleTaskFailureAfterTerminal 在任务进入 FAILED/TIMEOUT 终态后决定重试还是判实例失败。
//
//	重试：CAS FAILED/TIMEOUT -> PENDING 且 retry_count < retry_limit（SQL 原子判定）→ 重新入队
//	终止：重试预算耗尽 → 实例 FAILED + 级联取消其余任务
func (s *Scheduler) handleTaskFailureAfterTerminal(ctx context.Context, execID uuid.UUID, terminalStatus, reason string) {
	token := s.hooks.Token()
	if token == 0 {
		return
	}
	res, err := s.store.RetryResetToPending(ctx, execID, token, []string{terminalStatus})
	if err != nil {
		s.log.Warn("retry reset failed", "execution_id", execID, "err", err)
		return
	}
	if res.Fenced() {
		s.fenced("retry reset rejected by fencing token")
		return
	}
	if res.Applied() {
		if s.metrics != nil {
			s.metrics.TaskRetryTotal.Inc()
		}
		updated, err := s.store.GetTaskByExecID(ctx, execID)
		if err != nil {
			s.log.Warn("reload retried task failed", "execution_id", execID, "err", err)
			return
		}
		if updated.Status == store.TaskPending {
			s.log.Info("task scheduled for retry", "execution_id", execID, "node", updated.NodeName,
				"retry_count", updated.RetryCount, "retry_limit", updated.RetryLimit, "reason", reason)
			s.queue.Push(ctx, updated)
		}
		return
	}
	// 未生效：要么已被其它路径重置为 PENDING，要么重试预算耗尽（仍为 FAILED/TIMEOUT）
	if res.CurrentStatus == store.TaskPending {
		return
	}
	task, err := s.store.GetTaskByExecID(ctx, execID)
	if err != nil {
		return
	}
	if task.Status == store.TaskFailed || task.Status == store.TaskTimeout {
		s.onTerminalFailure(ctx, task, reason)
	}
}

// onTaskSuccess 在任务 CAS 为 SUCCESS 后：释放入度归零的子节点，并尝试把实例收尾为 SUCCESS。
func (s *Scheduler) onTaskSuccess(ctx context.Context, task *store.TaskExecution) {
	token := s.hooks.Token()
	if token == 0 {
		return
	}
	// 入度从 DB 推导：子节点 status=PENDING 且不存在未 SUCCESS 的父节点 → 可调度
	children, err := s.store.ListReadyChildren(ctx, task.InstanceID, task.NodeName)
	if err != nil {
		s.log.Warn("list ready children failed", "instance_id", task.InstanceID, "node", task.NodeName, "err", err)
	} else {
		for _, child := range children {
			s.queue.Push(ctx, child)
		}
	}
	done, err := s.store.FinalizeInstanceSuccess(ctx, task.InstanceID, token)
	if errors.Is(err, store.ErrFenced) {
		s.fenced("finalize instance success rejected by fencing token")
		return
	}
	if err != nil {
		s.log.Warn("finalize instance success failed", "instance_id", task.InstanceID, "err", err)
		return
	}
	if done {
		s.log.Info("job instance succeeded", "instance_id", task.InstanceID)
	}
}

// onTerminalFailure 在任务重试预算耗尽后调用：把实例判 FAILED 并取消其余任务。
func (s *Scheduler) onTerminalFailure(ctx context.Context, task *store.TaskExecution, reason string) {
	s.log.Warn("task terminally failed",
		"execution_id", task.ExecutionID, "instance_id", task.InstanceID, "node", task.NodeName,
		"status", task.Status, "retry_count", task.RetryCount, "retry_limit", task.RetryLimit, "reason", reason)
	_ = s.FailInstance(ctx, task.InstanceID)
}

// FailInstance 把实例 CAS 为 FAILED，并把剩余 PENDING/DISPATCHED/RUNNING 任务级联取消（CANCELLED），
// 同时通知对应 Worker kill 正在执行的子进程。整个操作幂等。
func (s *Scheduler) FailInstance(ctx context.Context, instanceID int64) error {
	token := s.hooks.Token()
	if token == 0 {
		return ErrNotLeader
	}
	applied, err := s.store.FinalizeInstanceFailed(ctx, instanceID, token)
	if errors.Is(err, store.ErrFenced) {
		s.fenced("finalize instance failed rejected by fencing token")
		return ErrNotLeader
	}
	if err != nil {
		return err
	}
	if applied {
		s.log.Info("job instance failed", "instance_id", instanceID)
	}
	cancelled, res, err := s.store.CancelTasksForInstance(ctx, instanceID, token)
	if errors.Is(err, store.ErrFenced) || res.Fenced() {
		s.fenced("cancel instance tasks rejected by fencing token")
		return ErrNotLeader
	}
	if err != nil {
		return err
	}
	for _, c := range cancelled {
		s.clearInflight(c.ExecutionID)
		if (c.PrevStatus == store.TaskDispatched || c.PrevStatus == store.TaskRunning) && c.WorkerID != nil {
			s.cancelOnWorker(*c.WorkerID, c.ExecutionID.String(), "instance failed")
		}
	}
	return nil
}

// cancelOnWorker 异步向 Worker 发送 Cancel RPC（尽力而为；Worker 不可达时由后续状态 CAS 兜底）。
func (s *Scheduler) cancelOnWorker(workerID, execID, reason string) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		addr, err := s.store.GetWorkerAddr(ctx, workerID)
		if err != nil || addr == "" {
			return
		}
		_, err = s.clients.Cancel(ctx, addr, &pb.CancelRequest{ExecutionId: execID, Reason: reason})
		if err != nil {
			s.log.Debug("cancel rpc failed", "execution_id", execID, "worker", workerID, "err", err)
		} else {
			s.log.Info("cancel rpc sent", "execution_id", execID, "worker", workerID, "reason", reason)
		}
	}()
}

func (s *Scheduler) appendLog(ctx context.Context, execID uuid.UUID, logs string) {
	if logs == "" {
		return
	}
	if err := s.store.InsertTaskLog(ctx, execID, logs); err != nil {
		s.log.Warn("insert task log failed", "execution_id", execID, "err", err)
	}
}

func accepted(reason string) *pb.ReportTaskResponse {
	return &pb.ReportTaskResponse{Accepted: true, Reason: reason}
}

func terminal(reason string) *pb.ReportTaskResponse {
	return &pb.ReportTaskResponse{Terminal: true, Reason: reason}
}

func retryable(reason string) *pb.ReportTaskResponse {
	return &pb.ReportTaskResponse{Retryable: true, Reason: reason}
}
