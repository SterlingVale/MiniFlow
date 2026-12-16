// Package worker 组装 Worker 运行时：gRPC WorkerService（Dispatch/Cancel）、心跳、
// 子进程任务执行器（runner）与任务状态上报（reporter）。
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	"miniflow/internal/cache"
	"miniflow/internal/metrics"
	"miniflow/internal/rpc"
	"miniflow/internal/rpc/pb"
	"miniflow/internal/store"
	"miniflow/internal/worker/heartbeat"
	"miniflow/internal/worker/reporter"
	"miniflow/internal/worker/runner"
)

// Config 是 Worker 运行时配置。
type Config struct {
	WorkerID      string
	Hostname      string
	AdvertiseAddr string // Master 访问本 Worker gRPC 的地址 host:port
	GrpcListen    string
	MetricsListen string   // 为空则不启动指标服务
	MasterAddrs   []string // Worker 上报状态用的 Master gRPC 地址列表

	MaxConcurrency    int
	HeartbeatInterval time.Duration
	HeartbeatTTL      time.Duration
	WorkDir           string
	MaxLogBytes       int
}

func (c *Config) applyDefaults() {
	if c.WorkerID == "" {
		c.WorkerID = c.Hostname
	}
	if c.Hostname == "" {
		c.Hostname = "worker"
	}
	if c.GrpcListen == "" {
		c.GrpcListen = ":9090"
	}
	if c.MaxConcurrency <= 0 {
		c.MaxConcurrency = 4
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 10 * time.Second
	}
	if c.HeartbeatTTL <= 0 {
		c.HeartbeatTTL = 30 * time.Second
	}
	if c.MaxLogBytes <= 0 {
		c.MaxLogBytes = 64 * 1024
	}
}

// Runtime 是 Worker 进程运行时。
type Runtime struct {
	cfg     Config
	store   *store.Store
	cache   *cache.Client
	metrics *metrics.WorkerMetrics
	log     *slog.Logger

	runner      *runner.Runner
	reporter    *reporter.Reporter
	rpcReporter *rpc.Reporter
	hb          *heartbeat.Looper
	grpcServer  *grpc.Server
	grpcLn      net.Listener
	metricsSrv  *http.Server
	metricsLn   net.Listener

	ctxMu    sync.RWMutex
	ctx      context.Context
	reportWG sync.WaitGroup
}

// New 创建 Worker 运行时。
func New(cfg Config, st *store.Store, c *cache.Client, m *metrics.WorkerMetrics, log *slog.Logger) *Runtime {
	cfg.applyDefaults()
	if log == nil {
		log = slog.Default()
	}
	r := &Runtime{
		cfg:     cfg,
		store:   st,
		cache:   c,
		metrics: m,
		log:     log.With("module", "worker", "worker_id", cfg.WorkerID),
	}
	r.rpcReporter = rpc.NewReporter(cfg.MasterAddrs, c, log)
	r.reporter = reporter.New(r.rpcReporter, cfg.WorkerID, log)
	r.runner = runner.New(runner.Config{
		WorkDir:        cfg.WorkDir,
		MaxConcurrency: cfg.MaxConcurrency,
		MaxLogBytes:    cfg.MaxLogBytes,
	}, log, runner.Callbacks{
		OnStart:  r.onTaskStart,
		OnFinish: r.onTaskFinish,
	})
	r.hb = heartbeat.New(heartbeat.Config{
		WorkerID: cfg.WorkerID,
		Host:     cfg.Hostname,
		Addr:     cfg.AdvertiseAddr,
		Interval: cfg.HeartbeatInterval,
		TTL:      cfg.HeartbeatTTL,
		Store:    st,
		Cache:    c,
		Metrics:  m,
		Log:      log,
		Snapshot: func() heartbeat.Snapshot {
			return heartbeat.Snapshot{ActiveTasks: r.runner.Active(), MaxConcurrency: r.cfg.MaxConcurrency}
		},
	})
	return r
}

func (r *Runtime) baseCtx() context.Context {
	r.ctxMu.RLock()
	defer r.ctxMu.RUnlock()
	if r.ctx != nil {
		return r.ctx
	}
	return context.Background()
}

// Run 启动 Worker：gRPC 服务、心跳循环、指标服务，直到 ctx 取消。
func (r *Runtime) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	r.ctxMu.Lock()
	r.ctx = runCtx
	r.ctxMu.Unlock()
	defer cancel()

	var err error
	r.grpcLn, err = net.Listen("tcp", r.cfg.GrpcListen)
	if err != nil {
		return fmt.Errorf("listen grpc %s: %w", r.cfg.GrpcListen, err)
	}
	if r.cfg.AdvertiseAddr == "" {
		port := r.grpcLn.Addr().(*net.TCPAddr).Port
		r.cfg.AdvertiseAddr = fmt.Sprintf("%s:%d", r.cfg.Hostname, port)
	}

	r.grpcServer = rpc.NewServer(r.log)
	pb.RegisterWorkerServiceServer(r.grpcServer, &workerGRPC{r: r})
	go func() {
		if err := r.grpcServer.Serve(r.grpcLn); err != nil {
			r.log.Debug("worker grpc server stopped", "err", err)
		}
	}()

	// 指标服务（可选）
	if r.cfg.MetricsListen != "" && r.metrics != nil {
		ln, err := net.Listen("tcp", r.cfg.MetricsListen)
		if err != nil {
			r.log.Warn("metrics listen failed, continue without metrics", "addr", r.cfg.MetricsListen, "err", err)
		} else {
			r.metricsLn = ln
			mux := http.NewServeMux()
			mux.Handle("GET /metrics", r.metrics.Handler())
			mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			})
			r.metricsSrv = &http.Server{Handler: mux}
			go func() {
				if err := r.metricsSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
					r.log.Debug("metrics server stopped", "err", err)
				}
			}()
		}
	}

	// 心跳循环
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		r.hb.Run(runCtx)
	}()

	r.log.Info("worker started",
		"grpc_listen", r.grpcLn.Addr().String(), "advertise_addr", r.cfg.AdvertiseAddr,
		"max_concurrency", r.cfg.MaxConcurrency, "master_addrs", r.cfg.MasterAddrs,
		"work_dir", r.cfg.WorkDir)

	<-ctx.Done()
	r.log.Info("worker shutting down")

	// 1. 先停止接受新任务（gRPC 停止服务）
	stopCh := make(chan struct{})
	go func() {
		r.grpcServer.GracefulStop()
		close(stopCh)
	}()
	select {
	case <-stopCh:
	case <-time.After(2 * time.Second):
		r.grpcServer.Stop()
	}

	// 2. 取消本节点所有运行中任务（SIGKILL 进程组），让 OnFinish 上报 FAILED（CAS 保护不会覆盖终态）
	shCtx, shCancel := context.WithTimeout(context.Background(), 5*time.Second)
	r.runner.Shutdown(shCtx, "worker shutting down")
	shCancel()

	// 3. 等待上报 goroutine 收尾（最多 3s）
	reportDone := make(chan struct{})
	go func() {
		r.reportWG.Wait()
		close(reportDone)
	}()
	select {
	case <-reportDone:
	case <-time.After(3 * time.Second):
	}

	// 4. 取消运行时上下文（结束心跳与仍在上报的重试）
	cancel()
	<-hbDone

	// 5. 标记下线：PG status=DEAD + 删除 Redis 心跳键（Master 下一轮扫描立即漂移任务）
	offCtx, offCancel := context.WithTimeout(context.Background(), 3*time.Second)
	if r.store != nil {
		if err := r.store.MarkWorkerOffline(offCtx, r.cfg.WorkerID); err != nil {
			r.log.Warn("mark worker offline failed", "err", err)
		}
	}
	r.hb.DeleteRedisHeartbeat(offCtx)
	offCancel()

	if r.metricsSrv != nil {
		mCtx, mCancel := context.WithTimeout(context.Background(), time.Second)
		_ = r.metricsSrv.Shutdown(mCtx)
		mCancel()
	}
	r.reporter.Close()
	return nil
}

// ---------------------------------------------------------------------------
// 上报回调（由 runner 在任务生命周期中调用）
// ---------------------------------------------------------------------------

func (r *Runtime) onTaskStart(task runner.Task, abort func(reason string)) {
	r.hb.Notify() // 负载变化：立即推送心跳，让 Master 选 Worker 时看到最新 active_tasks
	ctx := r.baseCtx()
	r.reportWG.Add(1)
	go func() {
		defer r.reportWG.Done()
		resp := r.reporter.ReportRunning(ctx, task)
		if resp == nil {
			return // Worker 正在关闭 / ctx 取消
		}
		if resp.Accepted {
			return
		}
		// 服务端明确拒绝（不可重试）：任务可能已被回滚 PENDING 或已终态，立即中止本地进程，避免无效执行
		r.log.Info("RUNNING report rejected by master, aborting local task",
			"execution_id", task.ExecutionID, "node", task.NodeName, "reason", resp.Reason, "terminal", resp.Terminal)
		abort("master rejected running report: " + resp.Reason)
	}()
}

func (r *Runtime) onTaskFinish(res *runner.Result) {
	r.hb.Notify()
	if r.metrics != nil {
		r.metrics.TaskExecutionDuration.WithLabelValues(res.Status).Observe(res.FinishedAt.Sub(res.StartedAt).Seconds())
	}
	// Redis ExecutionID 占位键：成功保留（TTL 24h），失败/超时/取消立即删除以便重试复用同一 ExecutionID
	if r.cache != nil {
		switch res.Status {
		case store.TaskSuccess:
			// 保留
		default:
			dctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_ = r.cache.DeleteExecKey(dctx, res.ExecutionID)
			cancel()
		}
	}
	ctx := r.baseCtx()
	r.reportWG.Add(1)
	go func() {
		defer r.reportWG.Done()
		resp := r.reporter.ReportResult(ctx, res)
		if resp == nil {
			r.log.Warn("final report not acknowledged before shutdown", "execution_id", res.ExecutionID, "status", res.Status)
			return
		}
		r.log.Info("task result reported", "execution_id", res.ExecutionID, "node", res.NodeName,
			"status", res.Status, "accepted", resp.Accepted, "terminal", resp.Terminal, "reason", resp.Reason)
	}()
}

// ---------------------------------------------------------------------------
// ExecutionID 幂等闸门（Redis 加速 + PostgreSQL 真相源 + 本地 runner 去重）
// ---------------------------------------------------------------------------

type gateDecision int

const (
	gateProceed gateDecision = iota
	gateDuplicateSuccess
	gateDuplicateReject
)

// executionKeyTTL 是 Redis 幂等占位键的 TTL（成功任务 24h 内重复下发直接判定重复）。
const executionKeyTTL = 24 * time.Hour

// idempotencyGate 在执行前检查 ExecutionID 是否已被执行过：
//   - Redis SETNX 占位成功 → 继续执行；
//   - 占位失败（键已存在）→ 以 PostgreSQL 中的任务状态为准：
//     SUCCESS → 跳过执行并补发成功上报（效果幂等）；
//     RUNNING/DISPATCHED → 另一份执行正在进行，拒绝重复执行；
//     其它（PENDING/FAILED/TIMEOUT/CANCELLED）→ 旧键已失效（例如重试复用同一 ExecutionID），清理后重新占位。
//
// Redis 不可用时直接放行（依赖 PG 唯一索引 + 状态机 CAS + 本地去重保证效果幂等）。
func (r *Runtime) idempotencyGate(ctx context.Context, execID string) gateDecision {
	if r.cache == nil {
		return gateProceed
	}
	ok, err := r.cache.AcquireExecKey(ctx, execID, executionKeyTTL)
	if err != nil {
		r.log.Debug("redis idempotency key unavailable, proceed with postgres CAS protection", "err", err)
		return gateProceed
	}
	if ok {
		return gateProceed
	}
	u, err := uuid.Parse(execID)
	if err != nil {
		return gateProceed
	}
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	task, err := r.store.GetTaskByExecID(pctx, u)
	if err != nil {
		// PG 也不可用：无法判断，选择执行；重复执行的副作用由 Master 侧 CAS 拒绝第二次结算。
		return gateProceed
	}
	switch task.Status {
	case store.TaskSuccess:
		return gateDuplicateSuccess
	case store.TaskRunning, store.TaskDispatched:
		return gateDuplicateReject
	default:
		_ = r.cache.DeleteExecKey(pctx, execID)
		if ok2, err := r.cache.AcquireExecKey(pctx, execID, executionKeyTTL); err == nil && !ok2 {
			return gateDuplicateReject
		}
		return gateProceed
	}
}

// ---------------------------------------------------------------------------
// gRPC WorkerService 实现
// ---------------------------------------------------------------------------

type workerGRPC struct {
	pb.UnimplementedWorkerServiceServer
	r *Runtime
}

// Dispatch 接收 Master 下发的任务：接受后异步执行并立即返回。
func (g *workerGRPC) Dispatch(ctx context.Context, req *pb.DispatchRequest) (*pb.DispatchResponse, error) {
	r := g.r
	task := runner.Task{
		ExecutionID:    req.GetExecutionId(),
		InstanceID:     req.GetInstanceId(),
		NodeName:       req.GetNodeName(),
		Command:        req.GetCommand(),
		Args:           req.GetArgs(),
		TimeoutSeconds: int(req.GetTimeoutSeconds()),
		RetryCount:     int(req.GetRetryCount()),
	}
	if task.ExecutionID == "" || task.Command == "" {
		return &pb.DispatchResponse{Accepted: false, Reason: "invalid task: execution_id and command are required"}, nil
	}

	// 本地已认识（运行中/刚完成）的 ExecutionID 直接交给 runner 去重（重复下发会被拒绝并补发上报）
	if !r.runner.IsKnown(task.ExecutionID) {
		switch r.idempotencyGate(ctx, task.ExecutionID) {
		case gateDuplicateSuccess:
			r.reportWG.Add(1)
			go func() {
				defer r.reportWG.Done()
				r.reporter.ReportDuplicateSuccess(r.baseCtx(), task.ExecutionID)
			}()
			r.log.Info("duplicate execution detected (already SUCCESS in postgres), skipped",
				"execution_id", task.ExecutionID, "node", task.NodeName)
			return &pb.DispatchResponse{Accepted: false, Duplicate: true, Reason: "duplicate: already SUCCESS"}, nil
		case gateDuplicateReject:
			r.log.Info("duplicate execution rejected (another attempt in progress)",
				"execution_id", task.ExecutionID, "node", task.NodeName)
			return &pb.DispatchResponse{Accepted: false, Duplicate: true, Reason: "duplicate: attempt already in progress"}, nil
		}
	}

	res := r.runner.Submit(task)
	if res.Accepted {
		return &pb.DispatchResponse{Accepted: true, Reason: res.Reason}, nil
	}
	if res.Duplicate {
		return &pb.DispatchResponse{Accepted: false, Duplicate: true, Reason: res.Reason}, nil
	}
	return &pb.DispatchResponse{Accepted: false, Reason: res.Reason}, nil
}

// Cancel 杀掉正在执行的 task 子进程组。
func (g *workerGRPC) Cancel(_ context.Context, req *pb.CancelRequest) (*pb.CancelResponse, error) {
	found := g.r.runner.Cancel(req.GetExecutionId(), req.GetReason())
	return &pb.CancelResponse{Found: found}, nil
}
