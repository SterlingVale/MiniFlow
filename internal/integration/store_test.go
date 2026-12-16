package integration

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"miniflow/internal/store"
)

const diamondDAG = `{
  "nodes": [
    {"name": "extract", "command": "/bin/sh", "args": ["-c", "echo extract"]},
    {"name": "transform_a", "command": "/bin/sh", "args": ["-c", "echo a"]},
    {"name": "transform_b", "command": "/bin/sh", "args": ["-c", "echo b"]},
    {"name": "load", "command": "/bin/sh", "args": ["-c", "echo load"]}
  ],
  "edges": [
    {"from": "extract", "to": "transform_a"},
    {"from": "extract", "to": "transform_b"},
    {"from": "transform_a", "to": "load"},
    {"from": "transform_b", "to": "load"}
  ]
}`

const singleDAG = `{"nodes":[{"name":"only","command":"/bin/sh","args":["-c","echo hi"]}],"edges":[]}`

func bgCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestStoreCASConcurrentTerminalTransition：并发上报同一任务的终态，只有一个 CAS 能生效。
func TestStoreCASConcurrentTerminalTransition(t *testing.T) {
	st := newTestStore(t)
	ctx := bgCtx(t)
	setEpoch(t, st, 5, "m1")

	job := createTestJob(t, st, "cas-job", 0, 30, nil, singleDAG)
	inst := createTestInstance(t, st, job, 5, "MANUAL")
	execID := inst.Tasks[0].ExecutionID

	if res, err := st.MarkDispatched(ctx, execID, "w1", 5); err != nil || !res.Applied() {
		t.Fatalf("MarkDispatched = (%+v, %v), want applied", res, err)
	}
	// 重复 DISPATCHED 必须 Conflict（不会重复覆盖）
	if res, err := st.MarkDispatched(ctx, execID, "w2", 5); err != nil || res.Outcome != store.OutcomeConflict || res.CurrentStatus != store.TaskDispatched {
		t.Fatalf("second MarkDispatched = (%+v, %v), want conflict/DISPATCHED", res, err)
	}
	if res, err := st.MarkRunning(ctx, execID, "w1", 5); err != nil || !res.Applied() {
		t.Fatalf("MarkRunning = (%+v, %v), want applied", res, err)
	}
	// RUNNING 之后再收到 DISPATCHED 的重复 CAS 不会回退状态
	if res, err := st.MarkDispatched(ctx, execID, "w1", 5); err != nil || res.Outcome != store.OutcomeConflict || res.CurrentStatus != store.TaskRunning {
		t.Fatalf("MarkDispatched on RUNNING = (%+v, %v), want conflict/RUNNING", res, err)
	}

	const workers = 24
	var applied, conflict, other atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		final := store.TaskSuccess
		if i%2 == 1 {
			final = store.TaskFailed
		}
		go func(final string) {
			defer wg.Done()
			<-start
			res, err := st.MarkTerminal(ctx, execID, 5, []string{store.TaskRunning}, final)
			if err != nil {
				other.Add(1)
				return
			}
			switch res.Outcome {
			case store.OutcomeApplied:
				applied.Add(1)
			case store.OutcomeConflict:
				conflict.Add(1)
			default:
				other.Add(1)
			}
		}(final)
	}
	close(start)
	wg.Wait()

	if other.Load() != 0 {
		t.Fatalf("unexpected errors/fenced outcomes: %d", other.Load())
	}
	if applied.Load() != 1 || conflict.Load() != workers-1 {
		t.Fatalf("applied=%d conflict=%d, want 1/%d", applied.Load(), conflict.Load(), workers-1)
	}

	task, err := st.GetTaskByExecID(ctx, execID)
	if err != nil {
		t.Fatalf("GetTaskByExecID: %v", err)
	}
	if task.Status != store.TaskSuccess && task.Status != store.TaskFailed {
		t.Fatalf("final status = %s", task.Status)
	}
	if task.Version != 3 {
		t.Fatalf("version = %d, want 3 (PENDING→DISPATCHED→RUNNING→terminal)", task.Version)
	}
	if task.FinishedAt == nil || task.StartedAt == nil {
		t.Fatalf("started_at/finished_at not set: %+v", task)
	}
	// 终态后的再次上报：Conflict 且带当前状态（幂等确认，不产生二次写）
	if res, err := st.MarkTerminal(ctx, execID, 5, []string{store.TaskRunning}, store.TaskSuccess); err != nil || res.Outcome != store.OutcomeConflict || res.CurrentStatus != task.Status {
		t.Fatalf("terminal re-report = (%+v, %v), want conflict with current status %s", res, err, task.Status)
	}
}

// TestStoreRetryBudgetConcurrent：重试预算在 SQL 内原子判定，并发情况下只有一次重置成功。
func TestStoreRetryBudgetConcurrent(t *testing.T) {
	st := newTestStore(t)
	ctx := bgCtx(t)
	setEpoch(t, st, 5, "m1")

	job := createTestJob(t, st, "retry-job", 1, 30, nil, singleDAG)
	inst := createTestInstance(t, st, job, 5, "MANUAL")
	task := inst.Tasks[0]
	if task.RetryLimit != 1 {
		t.Fatalf("snapshot retry_limit = %d, want 1", task.RetryLimit)
	}
	execID := task.ExecutionID
	apply := func(res store.TransitionResult, err error) store.TransitionResult {
		t.Helper()
		if err != nil || !res.Applied() {
			t.Fatalf("CAS = (%+v, %v), want applied", res, err)
		}
		return res
	}
	apply(st.MarkDispatched(ctx, execID, "w1", 5))
	apply(st.MarkRunning(ctx, execID, "w1", 5))

	const workers = 12
	var applied, conflict, other atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := st.RetryResetToPending(ctx, execID, 5, []string{store.TaskRunning})
			if err != nil {
				other.Add(1)
				return
			}
			switch res.Outcome {
			case store.OutcomeApplied:
				applied.Add(1)
			case store.OutcomeConflict:
				conflict.Add(1)
			default:
				other.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if other.Load() != 0 || applied.Load() != 1 || conflict.Load() != workers-1 {
		t.Fatalf("retry reset applied=%d conflict=%d other=%d, want 1/%d/0", applied.Load(), conflict.Load(), other.Load(), workers-1)
	}

	task, err := st.GetTaskByExecID(ctx, execID)
	if err != nil {
		t.Fatalf("GetTaskByExecID: %v", err)
	}
	if task.Status != store.TaskPending || task.RetryCount != 1 {
		t.Fatalf("after retry reset: status=%s retry_count=%d, want PENDING/1", task.Status, task.RetryCount)
	}
	if task.WorkerID != nil || task.StartedAt != nil || task.DispatchedAt != nil || task.FinishedAt != nil {
		t.Fatalf("retry reset must clear execution fields: %+v", task)
	}

	// 第二次执行再次失败：重试预算（1）已耗尽 → 重置必须失败且状态保持 RUNNING
	apply(st.MarkDispatched(ctx, execID, "w2", 5))
	apply(st.MarkRunning(ctx, execID, "w2", 5))
	res, err := st.RetryResetToPending(ctx, execID, 5, []string{store.TaskRunning})
	if err != nil || res.Outcome != store.OutcomeConflict || res.CurrentStatus != store.TaskRunning {
		t.Fatalf("exhausted retry reset = (%+v, %v), want conflict/RUNNING", res, err)
	}
	apply(st.MarkTerminal(ctx, execID, 5, []string{store.TaskRunning}, store.TaskFailed))
	task, _ = st.GetTaskByExecID(ctx, execID)
	if task.Status != store.TaskFailed || task.RetryCount != 1 {
		t.Fatalf("final: status=%s retry_count=%d, want FAILED/1", task.Status, task.RetryCount)
	}
	// ListRetryableTerminalTasks 不应再包含预算耗尽的失败任务
	retryable, err := st.ListRetryableTerminalTasks(ctx)
	if err != nil {
		t.Fatalf("ListRetryableTerminalTasks: %v", err)
	}
	if len(retryable) != 0 {
		t.Fatalf("retryable = %d tasks, want 0 (budget exhausted)", len(retryable))
	}
}

// TestStoreFencingRejectsStaleLeader：新 Master 推进 leader_epoch 后，旧 Master 的所有写路径被拒绝。
// 特别覆盖“旧 Leader 写一行新 Leader 从未碰过的 PENDING 任务”这一行级 fencing 挡不住的场景。
func TestStoreFencingRejectsStaleLeader(t *testing.T) {
	st := newTestStore(t)
	ctx := bgCtx(t)
	setEpoch(t, st, 5, "m1")

	job := createTestJob(t, st, "fence-job", 2, 30, nil, singleDAG)
	inst := createTestInstance(t, st, job, 5, "MANUAL")
	execID := inst.Tasks[0].ExecutionID // PENDING, fencing_token = 0（旧 Leader 创建，新 Leader 尚未触碰）

	// 新 Master 当选：epoch 推进到 10
	setEpoch(t, st, 10, "m2")

	// 1) 旧 Leader（token=5）尝试写“自己创建但新 Leader 从未碰过”的 PENDING 任务 → Fenced
	res, err := st.MarkDispatched(ctx, execID, "w1", 5)
	if err != nil || res.Outcome != store.OutcomeFenced {
		t.Fatalf("stale MarkDispatched = (%+v, %v), want FENCED", res, err)
	}
	task, _ := st.GetTaskByExecID(ctx, execID)
	if task.Status != store.TaskPending {
		t.Fatalf("stale write mutated task status to %s, want PENDING", task.Status)
	}
	if res, err := st.MarkTerminal(ctx, execID, 5, []string{store.TaskPending}, store.TaskFailed); err != nil || res.Outcome != store.OutcomeFenced {
		t.Fatalf("stale MarkTerminal = (%+v, %v), want FENCED", res, err)
	}
	if res, err := st.RetryResetToPending(ctx, execID, 5, []string{store.TaskPending}); err != nil || res.Outcome != store.OutcomeFenced {
		t.Fatalf("stale RetryResetToPending = (%+v, %v), want FENCED", res, err)
	}
	if res, err := st.MarkRunning(ctx, execID, "w1", 5); err != nil || res.Outcome != store.OutcomeFenced {
		t.Fatalf("stale MarkRunning = (%+v, %v), want FENCED", res, err)
	}

	// 2) 旧 Leader 触发新实例 → ErrFenced
	if _, err := st.CreateInstance(ctx, store.CreateInstanceParams{
		JobID: job.ID, JobName: job.Name, TriggerType: "MANUAL", Token: 5,
		Nodes: []store.NodeSpec{{Name: "only", Command: "/bin/sh", TimeoutSeconds: 30, ExecutionID: uuid.New()}},
	}); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("stale CreateInstance err = %v, want ErrFenced", err)
	}

	// 3) 旧 Leader 的实例级写/Worker 标记同样被拒绝
	if ok, err := st.FinalizeInstanceFailed(ctx, inst.InstanceID, 5); !errors.Is(err, store.ErrFenced) || ok {
		t.Fatalf("stale FinalizeInstanceFailed = (%v, %v), want (false, ErrFenced)", ok, err)
	}
	if _, res, err := st.CancelTasksForInstance(ctx, inst.InstanceID, 5); err != nil || res.Outcome != store.OutcomeFenced {
		t.Fatalf("stale CancelTasksForInstance = (%+v, %v), want FENCED", res, err)
	}

	// 4) 新 Leader（token=10）接管同一任务：全部写路径成功
	if res, err := st.MarkDispatched(ctx, execID, "w1", 10); err != nil || !res.Applied() {
		t.Fatalf("new MarkDispatched = (%+v, %v), want applied", res, err)
	}
	// 旧 Leader 的迟到 RUNNING 上报不能覆盖新 Leader 写入的状态
	if res, err := st.MarkRunning(ctx, execID, "w1", 5); err != nil || res.Outcome != store.OutcomeFenced {
		t.Fatalf("stale MarkRunning after new dispatch = (%+v, %v), want FENCED", res, err)
	}
	if res, err := st.MarkRunning(ctx, execID, "w1", 10); err != nil || !res.Applied() {
		t.Fatalf("new MarkRunning = (%+v, %v), want applied", res, err)
	}
	if res, err := st.MarkTerminal(ctx, execID, 10, []string{store.TaskRunning}, store.TaskSuccess); err != nil || !res.Applied() {
		t.Fatalf("new MarkTerminal = (%+v, %v), want applied", res, err)
	}
	// 旧 Leader 的失败上报被拒绝，任务保持 SUCCESS
	if res, err := st.MarkTerminal(ctx, execID, 5, []string{store.TaskRunning}, store.TaskFailed); err != nil || res.Outcome != store.OutcomeFenced {
		t.Fatalf("stale terminal = (%+v, %v), want FENCED", res, err)
	}
	task, _ = st.GetTaskByExecID(ctx, execID)
	if task.Status != store.TaskSuccess {
		t.Fatalf("task status = %s, want SUCCESS", task.Status)
	}
	// 新 Leader 收尾实例成功
	ok, err := st.FinalizeInstanceSuccess(ctx, inst.InstanceID, 10)
	if err != nil || !ok {
		t.Fatalf("new FinalizeInstanceSuccess = (%v, %v), want true", ok, err)
	}
	_ = inst
}

// TestStoreDerivedIndegreeAndReadyQueue：入度从 dag_edge + task_execution 推导，不持久化。
func TestStoreDerivedIndegreeAndReadyQueue(t *testing.T) {
	st := newTestStore(t)
	ctx := bgCtx(t)
	setEpoch(t, st, 7, "m1")

	job := createTestJob(t, st, "diamond", 0, 30, nil, diamondDAG)
	inst := createTestInstance(t, st, job, 7, "MANUAL")
	tasks := taskNames(inst.Tasks)
	if len(tasks) != 4 {
		t.Fatalf("created %d tasks, want 4", len(tasks))
	}

	ready := func() map[string]bool {
		t.Helper()
		list, err := st.ListReadyPending(ctx)
		if err != nil {
			t.Fatalf("ListReadyPending: %v", err)
		}
		out := map[string]bool{}
		for _, tk := range list {
			if tk.InstanceID == inst.InstanceID {
				out[tk.NodeName] = true
			}
		}
		return out
	}
	complete := func(name string) {
		t.Helper()
		tk := tasks[name]
		if res, err := st.MarkDispatched(ctx, tk.ExecutionID, "w1", 7); err != nil || !res.Applied() {
			t.Fatalf("dispatch %s: (%+v, %v)", name, res, err)
		}
		if res, err := st.MarkRunning(ctx, tk.ExecutionID, "w1", 7); err != nil || !res.Applied() {
			t.Fatalf("running %s: (%+v, %v)", name, res, err)
		}
		if res, err := st.MarkTerminal(ctx, tk.ExecutionID, 7, []string{store.TaskRunning}, store.TaskSuccess); err != nil || !res.Applied() {
			t.Fatalf("terminal %s: (%+v, %v)", name, res, err)
		}
	}

	// 初始：只有零入度的 extract 就绪
	if got := ready(); len(got) != 1 || !got["extract"] {
		t.Fatalf("initial ready = %v, want {extract}", got)
	}
	// 未全部完成时不能收尾实例
	if ok, err := st.FinalizeInstanceSuccess(ctx, inst.InstanceID, 7); err != nil || ok {
		t.Fatalf("premature FinalizeInstanceSuccess = (%v, %v), want false", ok, err)
	}

	complete("extract")
	// extract 完成后：两个子节点同时就绪（并行）
	if got := ready(); len(got) != 2 || !got["transform_a"] || !got["transform_b"] {
		t.Fatalf("ready after extract = %v, want {transform_a, transform_b}", got)
	}
	// ListReadyChildren：extract 的直接子节点此时均就绪
	children, err := st.ListReadyChildren(ctx, inst.InstanceID, "extract")
	if err != nil {
		t.Fatalf("ListReadyChildren(extract): %v", err)
	}
	if len(children) != 2 {
		t.Fatalf("ready children of extract = %d, want 2", len(children))
	}

	complete("transform_a")
	// 只完成一个父节点：load 仍未就绪（另一个父节点 transform_b 未完成）
	if got := ready(); len(got) != 1 || !got["transform_b"] {
		t.Fatalf("ready after transform_a = %v, want {transform_b}", got)
	}
	if children, err := st.ListReadyChildren(ctx, inst.InstanceID, "transform_a"); err != nil || len(children) != 0 {
		t.Fatalf("load should NOT be ready while transform_b pending: children=%d err=%v", len(children), err)
	}

	complete("transform_b")
	if got := ready(); len(got) != 1 || !got["load"] {
		t.Fatalf("ready after transform_b = %v, want {load}", got)
	}
	complete("load")
	if got := ready(); len(got) != 0 {
		t.Fatalf("ready after all done = %v, want empty", got)
	}
	// 全部 SUCCESS → 实例收尾 SUCCESS（幂等：第二次返回 false）
	if ok, err := st.FinalizeInstanceSuccess(ctx, inst.InstanceID, 7); err != nil || !ok {
		t.Fatalf("FinalizeInstanceSuccess = (%v, %v), want true", ok, err)
	}
	if ok, err := st.FinalizeInstanceSuccess(ctx, inst.InstanceID, 7); err != nil || ok {
		t.Fatalf("second FinalizeInstanceSuccess = (%v, %v), want false", ok, err)
	}
	instRow, err := st.GetInstance(ctx, inst.InstanceID)
	if err != nil || instRow.Status != "SUCCESS" || instRow.FinishedAt == nil {
		t.Fatalf("instance = %+v err=%v, want SUCCESS with finished_at", instRow, err)
	}
}

// TestStoreInstanceFailureCascade：终态失败 → 实例 FAILED → 其余任务级联 CANCELLED。
func TestStoreInstanceFailureCascade(t *testing.T) {
	st := newTestStore(t)
	ctx := bgCtx(t)
	setEpoch(t, st, 3, "m1")

	job := createTestJob(t, st, "cascade", 0, 30, nil, diamondDAG)
	inst := createTestInstance(t, st, job, 3, "MANUAL")
	extract := taskByName(t, inst.Tasks, "extract")
	dispatchedAt := time.Now()
	if res, err := st.MarkDispatched(ctx, extract.ExecutionID, "w1", 3); err != nil || !res.Applied() {
		t.Fatalf("dispatch: %+v %v", res, err)
	}
	if res, err := st.MarkRunning(ctx, extract.ExecutionID, "w1", 3); err != nil || !res.Applied() {
		t.Fatalf("running: %+v %v", res, err)
	}
	if res, err := st.MarkTerminal(ctx, extract.ExecutionID, 3, []string{store.TaskRunning}, store.TaskFailed); err != nil || !res.Applied() {
		t.Fatalf("terminal: %+v %v", res, err)
	}
	// 重试预算 0：RetryResetToPending 必须 Conflict（不会重新入队）
	if res, err := st.RetryResetToPending(ctx, extract.ExecutionID, 3, []string{store.TaskFailed}); err != nil || res.Outcome != store.OutcomeConflict {
		t.Fatalf("retry on exhausted budget = (%+v, %v), want conflict", res, err)
	}

	// 实例仍 RUNNING 且存在重试耗尽的失败任务 → ListRunningWithTerminalFailure 能发现
	ids, err := st.ListRunningWithTerminalFailure(ctx)
	if err != nil {
		t.Fatalf("ListRunningWithTerminalFailure: %v", err)
	}
	found := false
	for _, id := range ids {
		if id == inst.InstanceID {
			found = true
		}
	}
	if !found {
		t.Fatalf("ListRunningWithTerminalFailure = %v, want to include %d", ids, inst.InstanceID)
	}

	ok, err := st.FinalizeInstanceFailed(ctx, inst.InstanceID, 3)
	if err != nil || !ok {
		t.Fatalf("FinalizeInstanceFailed = (%v, %v), want true", ok, err)
	}
	if ok2, err := st.FinalizeInstanceFailed(ctx, inst.InstanceID, 3); err != nil || ok2 {
		t.Fatalf("second FinalizeInstanceFailed = (%v, %v), want false", ok2, err)
	}

	cancelled, res, err := st.CancelTasksForInstance(ctx, inst.InstanceID, 3)
	if err != nil || !res.Applied() {
		t.Fatalf("CancelTasksForInstance = (%+v, %v), want applied", res, err)
	}
	if len(cancelled) != 3 {
		t.Fatalf("cancelled %d tasks, want 3 remaining PENDING tasks", len(cancelled))
	}
	for _, c := range cancelled {
		if c.PrevStatus != store.TaskPending {
			t.Fatalf("cancelled task prev status = %s, want PENDING", c.PrevStatus)
		}
	}
	tasks, err := st.ListTasksByInstance(ctx, inst.InstanceID)
	if err != nil {
		t.Fatalf("ListTasksByInstance: %v", err)
	}
	counts := map[string]int{}
	for _, tk := range tasks {
		counts[tk.Status]++
	}
	if counts[store.TaskFailed] != 1 || counts[store.TaskCancelled] != 3 {
		t.Fatalf("final task status counts = %v, want FAILED:1 CANCELLED:3", counts)
	}
	// 已无活跃任务
	if cancellable, err := st.ListCancellableTasks(ctx, inst.InstanceID); err != nil || len(cancellable) != 0 {
		t.Fatalf("cancellable after cascade = %d err=%v, want 0", len(cancellable), err)
	}
	_ = dispatchedAt
}

// TestStoreWorkerHeartbeatDeadAndOrphanTasks：心跳超时 → Worker DEAD → 任务成为孤儿等待漂移。
func TestStoreWorkerHeartbeatDeadAndOrphanTasks(t *testing.T) {
	st := newTestStore(t)
	ctx := bgCtx(t)
	setEpoch(t, st, 4, "m1")

	job := createTestJob(t, st, "worker-job", 0, 30, nil, singleDAG)
	inst := createTestInstance(t, st, job, 4, "MANUAL")
	execID := inst.Tasks[0].ExecutionID

	if err := st.UpsertWorkerHeartbeat(ctx, store.WorkerHeartbeat{
		WorkerID: "w1", Host: "host1", Addr: "10.0.0.1:9090", ActiveTasks: 1, MaxConcurrency: 4, Status: store.WorkerAlive,
	}); err != nil {
		t.Fatalf("UpsertWorkerHeartbeat: %v", err)
	}
	w, err := st.GetWorker(ctx, "w1")
	if err != nil || w.Status != store.WorkerAlive || w.Addr == nil || *w.Addr != "10.0.0.1:9090" {
		t.Fatalf("GetWorker = (%+v, %v), want ALIVE with addr", w, err)
	}
	if addr, err := st.GetWorkerAddr(ctx, "w1"); err != nil || addr != "10.0.0.1:9090" {
		t.Fatalf("GetWorkerAddr = (%q, %v)", addr, err)
	}
	if res, err := st.MarkDispatched(ctx, execID, "w1", 4); err != nil || !res.Applied() {
		t.Fatalf("MarkDispatched: %+v %v", res, err)
	}
	// Worker 存活时任务不是孤儿
	if orphans, err := st.ListOrphanActiveTasks(ctx); err != nil || len(orphans) != 0 {
		t.Fatalf("orphans while worker ALIVE = %d err=%v, want 0", len(orphans), err)
	}
	// 心跳仍新鲜：以一小时前为阈值不能标 DEAD
	if dead, err := st.MarkWorkerDead(ctx, "w1", 4, time.Now().Add(-time.Hour)); err != nil || dead {
		t.Fatalf("MarkWorkerDead(fresh worker) = (%v, %v), want false", dead, err)
	}
	// 心跳超过阈值：标 DEAD
	dead, err := st.MarkWorkerDead(ctx, "w1", 4, time.Now().Add(time.Minute))
	if err != nil || !dead {
		t.Fatalf("MarkWorkerDead(stale worker) = (%v, %v), want true", dead, err)
	}
	if dead2, err := st.MarkWorkerDead(ctx, "w1", 4, time.Now().Add(time.Minute)); err != nil || dead2 {
		t.Fatalf("second MarkWorkerDead = (%v, %v), want false (already DEAD)", dead2, err)
	}
	// 旧 token 不能标 DEAD
	if err := st.UpsertWorkerHeartbeat(ctx, store.WorkerHeartbeat{WorkerID: "w1", Host: "host1", Addr: "10.0.0.1:9090", MaxConcurrency: 4, Status: store.WorkerAlive}); err != nil {
		t.Fatalf("re-upsert heartbeat: %v", err)
	}
	setEpoch(t, st, 9, "m2")
	if _, err := st.MarkWorkerDead(ctx, "w1", 4, time.Now().Add(time.Minute)); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("stale MarkWorkerDead err = %v, want ErrFenced", err)
	}
	if dead3, err := st.MarkWorkerDead(ctx, "w1", 9, time.Now().Add(time.Minute)); err != nil || !dead3 {
		t.Fatalf("new-leader MarkWorkerDead = (%v, %v), want true", dead3, err)
	}

	// 孤儿任务列表：Worker DEAD 后，其 DISPATCHED 任务应被列出
	orphans, err := st.ListOrphanActiveTasks(ctx)
	if err != nil {
		t.Fatalf("ListOrphanActiveTasks: %v", err)
	}
	if len(orphans) != 1 || orphans[0].ExecutionID != execID || orphans[0].Status != store.TaskDispatched {
		t.Fatalf("orphans = %+v, want the dispatched task on dead worker", orphans)
	}
	active, err := st.ListActiveTasksByWorker(ctx, "w1")
	if err != nil || len(active) != 1 {
		t.Fatalf("ListActiveTasksByWorker = %d err=%v, want 1", len(active), err)
	}
}

// TestStoreTaskTimeoutScan：任务级超时只取决于自身的 timeout_seconds，与心跳无关。
func TestStoreTaskTimeoutScan(t *testing.T) {
	st := newTestStore(t)
	ctx := bgCtx(t)
	setEpoch(t, st, 6, "m1")

	dagJSON := `{"nodes":[{"name":"slow","command":"/bin/sh","timeout_seconds":2}],"edges":[]}`
	job := createTestJob(t, st, "timeout-job", 0, 30, nil, dagJSON)
	inst := createTestInstance(t, st, job, 6, "MANUAL")
	tk := inst.Tasks[0]
	if tk.TimeoutSeconds != 2 {
		t.Fatalf("node timeout override = %d, want 2", tk.TimeoutSeconds)
	}
	if err := st.UpsertWorkerHeartbeat(ctx, store.WorkerHeartbeat{WorkerID: "w1", Host: "h1", Addr: "1.2.3.4:9090", ActiveTasks: 1, MaxConcurrency: 4, Status: store.WorkerAlive}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if res, err := st.MarkDispatched(ctx, tk.ExecutionID, "w1", 6); err != nil || !res.Applied() {
		t.Fatalf("dispatch: %+v %v", res, err)
	}
	// 刚下发：未超时
	if timedOut, err := st.ListTimedOutTasks(ctx); err != nil || len(timedOut) != 0 {
		t.Fatalf("timed out immediately = %d err=%v, want 0", len(timedOut), err)
	}
	// 模拟 3 秒前已下发（超时阈值 2 秒）
	if _, err := st.Pool().Exec(ctx, `UPDATE task_execution SET dispatched_at = NOW() - INTERVAL '3 seconds' WHERE execution_id = $1::uuid`, tk.ExecutionID.String()); err != nil {
		t.Fatalf("backdate dispatched_at: %v", err)
	}
	timedOut, err := st.ListTimedOutTasks(ctx)
	if err != nil {
		t.Fatalf("ListTimedOutTasks: %v", err)
	}
	if len(timedOut) != 1 || timedOut[0].ExecutionID != tk.ExecutionID {
		t.Fatalf("timed out = %+v, want slow task", timedOut)
	}
	// 进入 RUNNING 后同样按 started_at 判定
	if res, err := st.MarkRunning(ctx, tk.ExecutionID, "w1", 6); err != nil || !res.Applied() {
		t.Fatalf("running: %+v %v", res, err)
	}
	if _, err := st.Pool().Exec(ctx, `UPDATE task_execution SET started_at = NOW() - INTERVAL '5 seconds' WHERE execution_id = $1::uuid`, tk.ExecutionID.String()); err != nil {
		t.Fatalf("backdate started_at: %v", err)
	}
	timedOut, err = st.ListTimedOutTasks(ctx)
	if err != nil || len(timedOut) != 1 || timedOut[0].Status != store.TaskRunning {
		t.Fatalf("timed out running = %+v err=%v, want slow RUNNING task", timedOut, err)
	}
}

// TestStoreJobCRUD：任务定义增删改查与删除保护。
func TestStoreJobCRUD(t *testing.T) {
	st := newTestStore(t)
	ctx := bgCtx(t)

	cron := "*/5 * * * *"
	job := createTestJob(t, st, "crud-job", 1, 60, &cron, singleDAG)
	if job.ID == 0 || job.Name != "crud-job" || job.CronExpr == nil || *job.CronExpr != cron {
		t.Fatalf("created job = %+v", job)
	}
	got, err := st.GetJob(ctx, job.ID)
	if err != nil || got.Name != "crud-job" || !got.Enabled {
		t.Fatalf("GetJob = (%+v, %v)", got, err)
	}
	crons, err := st.ListEnabledCronJobs(ctx)
	if err != nil || len(crons) != 1 || crons[0].ID != job.ID {
		t.Fatalf("ListEnabledCronJobs = (%+v, %v), want the job", crons, err)
	}
	// 禁用后不再出现在 cron 列表
	got.Enabled = false
	got.Name = "crud-job-renamed"
	got.RetryLimit = 3
	updated, err := st.UpdateJob(ctx, got)
	if err != nil || updated.Enabled || updated.Name != "crud-job-renamed" || updated.RetryLimit != 3 {
		t.Fatalf("UpdateJob = (%+v, %v)", updated, err)
	}
	crons, err = st.ListEnabledCronJobs(ctx)
	if err != nil || len(crons) != 0 {
		t.Fatalf("ListEnabledCronJobs after disable = %d err=%v, want 0", len(crons), err)
	}
	if _, err := st.GetJob(ctx, 999999); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetJob(missing) err = %v, want ErrNotFound", err)
	}

	// 没有实例时可以删除
	if err := st.DeleteJob(ctx, job.ID); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	if _, err := st.GetJob(ctx, job.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("job still exists after delete: %v", err)
	}

	// 有历史实例时禁止删除
	job2 := createTestJob(t, st, "has-instance", 0, 30, nil, singleDAG)
	setEpoch(t, st, 1, "m1")
	_ = createTestInstance(t, st, job2, 1, "MANUAL")
	if err := st.DeleteJob(ctx, job2.ID); !errors.Is(err, store.ErrJobHasInstances) {
		t.Fatalf("DeleteJob(with instances) err = %v, want ErrJobHasInstances", err)
	}
}
