// Package scheduler 实现 Master 的调度核心：
//
//	内存队列(chan 去重) → 选 Worker(最小堆, 负载最低且未达并发上限)
//	→ CAS PENDING->DISPATCHED(带 Fencing Token) → gRPC Dispatch(Worker)
//	→ 失败则 CAS 回滚 DISPATCHED->PENDING(retry_count+1)
//
// 关键顺序：先写 DB（DISPATCHED）再发 RPC。这样 Master 在两步之间宕机时，
// 任务仍会以 DISPATCHED 状态留在 DB，被新 Master 的 Failure Detector 超时兜底，不会丢失。
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"miniflow/internal/cache"
	"miniflow/internal/master/dag"
	"miniflow/internal/metrics"
	"miniflow/internal/rpc"
	"miniflow/internal/rpc/pb"
	"miniflow/internal/store"
)

var (
	// ErrNotLeader 表示当前 Master 不持有 Fencing Token（Standby 或已退位）。
	ErrNotLeader = errors.New("scheduler: not leader")
	// ErrJobDisabled 表示任务定义已被禁用。
	ErrJobDisabled = errors.New("scheduler: job is disabled")
)

// Config 是调度器配置。
type Config struct {
	QueueCapacity   int
	DispatchWorkers int
	DispatchTimeout time.Duration
	NoWorkerBackoff time.Duration
	RetryBackoff    time.Duration
	WorkerTimeout   time.Duration
}

// Hooks 把调度器与选主/主控运行时解耦。
type Hooks struct {
	// Token 返回当前 Fencing Token（0 表示非 Leader）。
	Token func() int64
	// OnFenced 在检测到 Fencing Token 过期时调用：立即退出 Active。
	OnFenced func(reason string)
}

// Scheduler 是一个任期（term）内的调度器实例；每次选主成功都会创建新的实例（丢弃旧队列）。
type Scheduler struct {
	cfg     Config
	store   *store.Store
	cache   *cache.Client
	clients *rpc.WorkerClientPool
	metrics *metrics.MasterMetrics
	log     *slog.Logger
	hooks   Hooks

	queue *Queue

	inflightMu     sync.Mutex
	inflight       map[uuid.UUID]string // execID -> 预留/在途的 workerID
	inflightCounts map[string]int       // workerID -> 本 Master 预留/在途任务数

	// wakeCh 是“容量释放”事件：任务完成/取消释放 inflight 名额时唤醒等待中的下发协程，
	// 避免无 Worker 容量时靠固定 sleep 轮询导致吞吐被退避间隔封顶。
	wakeCh chan struct{}
}

// New 创建调度器。
func New(st *store.Store, c *cache.Client, clients *rpc.WorkerClientPool, m *metrics.MasterMetrics, log *slog.Logger, cfg Config, hooks Hooks) *Scheduler {
	if cfg.QueueCapacity <= 0 {
		cfg.QueueCapacity = 20000
	}
	if cfg.DispatchWorkers <= 0 {
		cfg.DispatchWorkers = 8
	}
	if cfg.DispatchTimeout <= 0 {
		cfg.DispatchTimeout = 3 * time.Second
	}
	if cfg.NoWorkerBackoff <= 0 {
		cfg.NoWorkerBackoff = 25 * time.Millisecond
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = 50 * time.Millisecond
	}
	if cfg.WorkerTimeout <= 0 {
		cfg.WorkerTimeout = 30 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	s := &Scheduler{
		cfg:            cfg,
		store:          st,
		cache:          c,
		clients:        clients,
		metrics:        m,
		log:            log.With("module", "scheduler"),
		hooks:          hooks,
		inflight:       make(map[uuid.UUID]string),
		inflightCounts: make(map[string]int),
		wakeCh:         make(chan struct{}, 1),
	}
	depthHook := func(int) {}
	if m != nil {
		depthHook = func(d int) { m.QueueDepth.Set(float64(d)) }
	}
	s.queue = NewQueue(cfg.QueueCapacity, depthHook)
	return s
}

// Queue 暴露队列（测试 / 恢复管理器使用）。
func (s *Scheduler) Queue() *Queue { return s.queue }

// Enqueue 把任务放入内存队列（去重）。ctx 通常是任期上下文。
func (s *Scheduler) Enqueue(ctx context.Context, task *store.TaskExecution) bool {
	return s.queue.Push(ctx, task)
}

// enqueueAfter 延迟入队（用于无可用 Worker 或下发失败后的退避重试）。
func (s *Scheduler) enqueueAfter(ctx context.Context, task *store.TaskExecution, delay time.Duration) {
	if delay <= 0 {
		s.queue.Push(ctx, task)
		return
	}
	go func() {
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if ctx.Err() == nil {
			s.queue.Push(ctx, task)
		}
	}()
}

// Run 启动 DispatchWorkers 个下发协程并阻塞直到 ctx 取消。
func (s *Scheduler) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < s.cfg.DispatchWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.dispatchLoop(ctx)
		}()
	}
	wg.Wait()
}

func (s *Scheduler) dispatchLoop(ctx context.Context) {
	for {
		task, ok := s.queue.Pop(ctx)
		if !ok {
			return
		}
		s.dispatchOne(ctx, task)
	}
}

// dispatchOne 完成单个任务的下发闭环（详见包注释的严格顺序）。
func (s *Scheduler) dispatchOne(ctx context.Context, task *store.TaskExecution) {
	stepStart := time.Now()
	token := s.hooks.Token()
	if token == 0 {
		return // 已不是 Leader：直接放弃，任务仍在 DB 中为 PENDING，由新 Master 恢复
	}

	// 1. 选择 Worker 并预留负载（Redis 心跳优先，PG 兜底）
	worker, ok := s.reserveWorker(ctx, task.ExecutionID)
	if !ok {
		s.metrics.DispatchTotal.WithLabelValues("no_worker").Inc()
		// 没有可用 Worker：DB 中仍是 PENDING。等待“容量释放”事件（任务完成会立即唤醒）
		// 或短退避超时后重新入队，避免固定长 sleep 把吞吐封顶。
		if !s.waitForCapacity(ctx) {
			return
		}
		s.queue.Push(ctx, task)
		return
	}

	// 2. CAS：PENDING -> DISPATCHED（带 Fencing Token + epoch 守卫）
	res, err := s.store.MarkDispatched(ctx, task.ExecutionID, worker.WorkerID, token)
	if err != nil {
		s.clearInflight(task.ExecutionID)
		s.log.Warn("mark dispatched failed", "execution_id", task.ExecutionID, "err", err)
		s.enqueueAfter(ctx, task, s.cfg.NoWorkerBackoff)
		return
	}
	if res.Fenced() {
		s.clearInflight(task.ExecutionID)
		s.fenced("mark dispatched rejected by fencing token")
		return
	}
	if !res.Applied() {
		// 状态已被并发修改（例如被对账恢复流程改了、被取消等）：放弃，不重试。
		s.clearInflight(task.ExecutionID)
		s.metrics.DispatchTotal.WithLabelValues("conflict").Inc()
		return
	}

	// 3. gRPC 调用 Worker.Dispatch（先写 DB 再 RPC）
	req := &pb.DispatchRequest{
		ExecutionId:    task.ExecutionID.String(),
		InstanceId:     task.InstanceID,
		NodeName:       task.NodeName,
		Command:        task.Command,
		Args:           task.Args,
		TimeoutSeconds: int32(task.TimeoutSeconds),
		RetryCount:     int32(task.RetryCount),
	}
	resp, err := s.clients.Dispatch(ctx, worker.Addr, req)
	if err == nil && resp.GetAccepted() {
		s.metrics.DispatchTotal.WithLabelValues("dispatched").Inc()
		if !task.QueuedAt.IsZero() {
			s.metrics.DispatchLatency.Observe(time.Since(task.QueuedAt).Seconds())
		}
		if s.metrics.DispatchStep != nil {
			s.metrics.DispatchStep.Observe(time.Since(stepStart).Seconds())
		}
		return
	}
	if err == nil && resp.GetDuplicate() {
		// Worker 上已有该 ExecutionID 的执行记录（去重命中）：
		// 保持 DISPATCHED，Worker 会异步补发最终结果上报，由 CAS 结算。
		s.metrics.DispatchTotal.WithLabelValues("duplicate").Inc()
		s.log.Info("worker reported duplicate execution, awaiting its report",
			"execution_id", task.ExecutionID, "worker", worker.WorkerID)
		return
	}

	// 4. RPC 失败 / Worker 拒绝（at_capacity 等）：CAS 回滚 DISPATCHED -> PENDING（retry_count+1）
	reason := ""
	if err != nil {
		reason = err.Error()
	} else {
		reason = resp.GetReason()
	}
	s.metrics.DispatchTotal.WithLabelValues("rpc_failed").Inc()
	s.log.Warn("dispatch rpc failed, rolling back",
		"execution_id", task.ExecutionID, "worker", worker.WorkerID, "reason", reason)
	s.clearInflight(task.ExecutionID)
	s.handleDispatchFailure(ctx, task, token)
}

// handleDispatchFailure 把 DISPATCHED 回滚为 PENDING 并 retry_count+1；
// 若重试预算已耗尽则转 FAILED 并走终态失败流程。
func (s *Scheduler) handleDispatchFailure(ctx context.Context, task *store.TaskExecution, token int64) {
	res, err := s.store.RetryResetToPending(ctx, task.ExecutionID, token, []string{store.TaskDispatched})
	if err != nil {
		s.log.Warn("rollback dispatch failed", "execution_id", task.ExecutionID, "err", err)
		return // 状态保持 DISPATCHED，由 Failure Detector 超时兜底
	}
	if res.Fenced() {
		s.fenced("rollback dispatch rejected by fencing token")
		return
	}
	if res.Applied() {
		s.metrics.TaskRetryTotal.Inc()
		if updated, err := s.store.GetTaskByExecID(ctx, task.ExecutionID); err == nil && updated.Status == store.TaskPending {
			s.enqueueAfter(ctx, updated, s.cfg.RetryBackoff)
		}
		return
	}
	// 回滚失败：如果仍处于 DISPATCHED，说明 retry_count 已达到 retry_limit（SQL 未命中）→ 终态 FAILED。
	if res.CurrentStatus == store.TaskDispatched {
		termRes, err := s.store.MarkTerminal(ctx, task.ExecutionID, token, []string{store.TaskDispatched}, store.TaskFailed)
		if err != nil {
			s.log.Warn("mark dispatch-exhausted task failed", "execution_id", task.ExecutionID, "err", err)
			return
		}
		if termRes.Fenced() {
			s.fenced("mark failed rejected by fencing token")
			return
		}
		if termRes.Applied() {
			if updated, err := s.store.GetTaskByExecID(ctx, task.ExecutionID); err == nil {
				s.onTerminalFailure(ctx, updated, "dispatch failed and retry budget exhausted")
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Trigger：一次触发 = 创建 job_instance + dag_edge + task_execution 快照 + 入度为 0 的节点入队
// ---------------------------------------------------------------------------

// TriggerJob 触发一个任务定义，返回新建的实例 ID。
func (s *Scheduler) TriggerJob(ctx context.Context, jobID int64, triggerType string) (int64, error) {
	token := s.hooks.Token()
	if token == 0 {
		return 0, ErrNotLeader
	}
	job, err := s.store.GetJob(ctx, jobID)
	if err != nil {
		return 0, err
	}
	if !job.Enabled {
		return 0, ErrJobDisabled
	}

	// DAG 解析 + 环检测（记录解析耗时指标）
	parseStart := time.Now()
	g, err := dag.Parse(job.DAGJSON)
	if s.metrics != nil {
		s.metrics.DAGParseDuration.Observe(time.Since(parseStart).Seconds())
	}
	if err != nil {
		return 0, fmt.Errorf("parse dag: %w", err)
	}

	// 构造节点快照（拓扑序，保证 task_execution 插入顺序稳定）
	nodes := make([]store.NodeSpec, 0, len(g.Order))
	for _, name := range g.Order {
		n := g.Nodes[name]
		timeout := job.TimeoutSeconds
		if n.TimeoutSeconds > 0 {
			timeout = n.TimeoutSeconds // 节点级超时覆盖任务默认值
		}
		args := n.Args
		if args == nil {
			args = []string{}
		}
		nodes = append(nodes, store.NodeSpec{
			Name:           n.Name,
			Command:        n.Command,
			Args:           args,
			TimeoutSeconds: timeout,
			RetryLimit:     job.RetryLimit,
			ExecutionID:    uuid.New(),
		})
	}
	edges := make([]store.EdgeSpec, 0, len(g.Spec.Edges))
	for _, e := range g.EdgeList() {
		edges = append(edges, store.EdgeSpec{From: e.From, To: e.To})
	}

	created, err := s.store.CreateInstance(ctx, store.CreateInstanceParams{
		JobID:       job.ID,
		JobName:     job.Name,
		TriggerType: triggerType,
		Token:       token,
		Nodes:       nodes,
		Edges:       edges,
	})
	if errors.Is(err, store.ErrFenced) {
		s.fenced("create instance rejected by fencing token")
		return 0, ErrNotLeader
	}
	if err != nil {
		return 0, err
	}

	// 入度为 0 的节点立即入队
	zero := make(map[string]struct{}, len(g.ZeroIndegree()))
	for _, n := range g.ZeroIndegree() {
		zero[n] = struct{}{}
	}
	for _, t := range created.Tasks {
		if _, ok := zero[t.NodeName]; ok {
			s.queue.Push(ctx, t)
		}
	}
	if s.metrics != nil {
		s.metrics.TasksTriggered.WithLabelValues(job.Name, triggerType).Inc()
	}
	s.log.Info("job instance created", "instance_id", created.InstanceID, "job", job.Name,
		"trigger", triggerType, "nodes", len(nodes), "edges", len(edges))
	return created.InstanceID, nil
}

// ---------------------------------------------------------------------------
// Worker 选择与在途负载跟踪
// ---------------------------------------------------------------------------

// reserveWorker 选出负载最低的 Worker 并预留一个并发名额（原子操作，防并发下发超卖）。
func (s *Scheduler) reserveWorker(ctx context.Context, execID uuid.UUID) (workerCandidate, bool) {
	base, err := s.workerCandidates(ctx)
	if err != nil {
		s.log.Warn("list worker candidates failed", "err", err)
		return workerCandidate{}, false
	}
	s.inflightMu.Lock()
	defer s.inflightMu.Unlock()
	adjusted := make([]workerCandidate, len(base))
	for i, c := range base {
		c.Active += s.inflightCounts[c.WorkerID]
		adjusted[i] = c
	}
	w, ok := pickLeastLoadedWorker(adjusted)
	if !ok {
		return workerCandidate{}, false
	}
	s.inflight[execID] = w.WorkerID
	s.inflightCounts[w.WorkerID]++
	return w, true
}

// clearInflight 释放预留/在途计数（幂等：对同一个 execID 多次调用只有第一次生效）。
// 释放成功后唤醒一个等待容量的下发协程。
func (s *Scheduler) clearInflight(execID uuid.UUID) {
	s.inflightMu.Lock()
	freed := s.clearInflightLocked(execID)
	s.inflightMu.Unlock()
	if freed {
		s.wakeDispatch()
	}
}

// wakeDispatch 非阻塞通知“有容量释放”。
func (s *Scheduler) wakeDispatch() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// waitForCapacity 等待容量释放事件或短退避超时；ctx 取消时返回 false。
func (s *Scheduler) waitForCapacity(ctx context.Context) bool {
	timer := time.NewTimer(s.cfg.NoWorkerBackoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-s.wakeCh:
		return true
	case <-timer.C:
		return true
	}
}

func (s *Scheduler) clearInflightLocked(execID uuid.UUID) bool {
	w, ok := s.inflight[execID]
	if !ok {
		return false
	}
	delete(s.inflight, execID)
	if n := s.inflightCounts[w] - 1; n <= 0 {
		delete(s.inflightCounts, w)
	} else {
		s.inflightCounts[w] = n
	}
	return true
}

func (s *Scheduler) inflightCount(workerID string) int {
	s.inflightMu.Lock()
	defer s.inflightMu.Unlock()
	return s.inflightCounts[workerID]
}

// workerCandidates 读取可用 Worker 快照：优先 Redis 心跳缓存，失败/为空时回退 PostgreSQL。
func (s *Scheduler) workerCandidates(ctx context.Context) ([]workerCandidate, error) {
	if s.cache != nil {
		hbs, err := s.cache.ListHeartbeats(ctx)
		if err == nil && len(hbs) > 0 {
			now := time.Now()
			out := make([]workerCandidate, 0, len(hbs))
			for _, hb := range hbs {
				if hb.WorkerID == "" || hb.Addr == "" {
					continue
				}
				// Redis key 的 TTL 只是粗粒度过期；再按心跳时间戳精确判定存活。
				if hb.Timestamp > 0 && now.Sub(time.UnixMilli(hb.Timestamp)) > s.cfg.WorkerTimeout {
					continue
				}
				out = append(out, workerCandidate{
					WorkerID:       hb.WorkerID,
					Addr:           hb.Addr,
					Active:         hb.ActiveTasks,
					MaxConcurrency: hb.MaxConcurrency,
				})
			}
			if len(out) > 0 {
				return out, nil
			}
		} else if err != nil {
			s.log.Debug("redis heartbeat read failed, fallback to postgres", "err", err)
		}
	}
	// PG 兜底：Redis 丢失不影响正确性
	workers, err := s.store.ListWorkers(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	alive := make([]store.Worker, 0, len(workers))
	for _, w := range workers {
		if w.Status != store.WorkerAlive || w.LastHeartbeat == nil {
			continue
		}
		if now.Sub(*w.LastHeartbeat) > s.cfg.WorkerTimeout {
			continue
		}
		alive = append(alive, w)
	}
	return workersToCandidates(alive, nil), nil
}

// Token 返回当前 Token（测试用）。
func (s *Scheduler) Token() int64 { return s.hooks.Token() }

func (s *Scheduler) fenced(reason string) {
	if s.metrics != nil {
		s.metrics.DBWriteRejected.Inc()
	}
	s.log.Warn("fenced by newer master, stepping down", "reason", reason)
	if s.hooks.OnFenced != nil {
		s.hooks.OnFenced(reason)
	}
}

func nowUTC() time.Time { return time.Now().UTC() }

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
