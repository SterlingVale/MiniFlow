// Package master 组装 Master 运行时：选主、DAG 调度、故障检测、恢复、gRPC 服务、
// HTTP 管理接口（/metrics、/internal/trigger 等）与 Cron 触发器。
package master

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"miniflow/internal/cache"
	"miniflow/internal/master/detector"
	"miniflow/internal/master/election"
	"miniflow/internal/master/recovery"
	"miniflow/internal/master/scheduler"
	"miniflow/internal/metrics"
	"miniflow/internal/rpc"
	"miniflow/internal/rpc/pb"
	"miniflow/internal/store"
)

// Config 是 Master 运行时配置。
type Config struct {
	DSN           string // PostgreSQL DSN（选主专用连接池使用）
	MasterID      string
	GrpcListen    string
	GrpcAdvertise string // Worker 能访问到的 gRPC 地址 host:port；为空时取监听地址
	HTTPListen    string
	HTTPAdvertise string // Console 能访问到的 HTTP 地址 host:port；为空时取监听地址
	LockID        int64  // 0 表示使用 election.DefaultLockID

	ElectionRetryInterval time.Duration
	KeepaliveInterval     time.Duration
	LeaderTTL             time.Duration

	DetectorInterval time.Duration
	WorkerTimeout    time.Duration

	DispatchWorkers int
	DispatchTimeout time.Duration
	NoWorkerBackoff time.Duration
	RetryBackoff    time.Duration
	QueueCapacity   int

	ReconcileInterval     time.Duration
	CronReloadInterval    time.Duration
	DisableCron           bool // 测试可关闭 cron
	DisableInitialRecover bool // 测试可关闭启动恢复
}

func (c *Config) applyDefaults() {
	if c.MasterID == "" {
		c.MasterID = "master"
	}
	if c.GrpcListen == "" {
		c.GrpcListen = ":9090"
	}
	if c.HTTPListen == "" {
		c.HTTPListen = ":8081"
	}
	if c.ElectionRetryInterval <= 0 {
		c.ElectionRetryInterval = time.Second
	}
	if c.KeepaliveInterval <= 0 {
		c.KeepaliveInterval = 2 * time.Second
	}
	if c.LeaderTTL <= 0 {
		c.LeaderTTL = 10 * time.Second
	}
	if c.DetectorInterval <= 0 {
		c.DetectorInterval = 5 * time.Second
	}
	if c.WorkerTimeout <= 0 {
		c.WorkerTimeout = 30 * time.Second
	}
	if c.DispatchWorkers <= 0 {
		c.DispatchWorkers = 8
	}
	if c.DispatchTimeout <= 0 {
		c.DispatchTimeout = 3 * time.Second
	}
	if c.NoWorkerBackoff <= 0 {
		c.NoWorkerBackoff = 25 * time.Millisecond
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = 50 * time.Millisecond
	}
	if c.QueueCapacity <= 0 {
		c.QueueCapacity = 20000
	}
	if c.ReconcileInterval <= 0 {
		c.ReconcileInterval = 10 * time.Second
	}
	if c.CronReloadInterval <= 0 {
		c.CronReloadInterval = 15 * time.Second
	}
}

// termState 表示一次任期（从当选到退位）内的运行时状态。
type termState struct {
	token  int64
	ctx    context.Context
	cancel context.CancelFunc
	sched  *scheduler.Scheduler
	wg     sync.WaitGroup
	done   chan struct{}
}

// Runtime 是 Master 进程运行时。
type Runtime struct {
	cfg     Config
	store   *store.Store
	cache   *cache.Client
	metrics *metrics.MasterMetrics
	log     *slog.Logger
	elector *election.Elector
	clients *rpc.WorkerClientPool

	grpcServer *grpc.Server
	grpcLn     net.Listener
	httpServer *http.Server
	httpLn     net.Listener

	termMu sync.RWMutex
	term   *termState
}

// New 创建 Master 运行时。
func New(cfg Config, st *store.Store, c *cache.Client, m *metrics.MasterMetrics, log *slog.Logger) *Runtime {
	cfg.applyDefaults()
	if log == nil {
		log = slog.Default()
	}
	if c == nil || m == nil {
		panic("master.New: cache and metrics are required")
	}
	r := &Runtime{
		cfg:     cfg,
		store:   st,
		cache:   c,
		metrics: m,
		log:     log.With("module", "master"),
		clients: rpc.NewWorkerClientPool(cfg.DispatchTimeout, log),
	}
	el := election.New(cfg.DSN, cfg.MasterID, cfg.ElectionRetryInterval, cfg.KeepaliveInterval, log)
	el.SetLockID(cfg.LockID)
	el.OnChange = r.onLockChange
	r.elector = el
	return r
}

// Run 启动 gRPC/HTTP 服务并运行选主循环，直到 ctx 取消。
func (r *Runtime) Run(ctx context.Context) error {
	var err error
	r.grpcLn, err = net.Listen("tcp", r.cfg.GrpcListen)
	if err != nil {
		return err
	}
	if r.cfg.GrpcAdvertise == "" {
		r.cfg.GrpcAdvertise = r.grpcLn.Addr().String()
	}
	r.httpLn, err = net.Listen("tcp", r.cfg.HTTPListen)
	if err != nil {
		_ = r.grpcLn.Close()
		return err
	}
	if r.cfg.HTTPAdvertise == "" {
		r.cfg.HTTPAdvertise = r.httpLn.Addr().String()
	}

	r.grpcServer = rpc.NewServer(r.log)
	pb.RegisterMasterServiceServer(r.grpcServer, &masterGRPC{r: r})
	go func() {
		if err := r.grpcServer.Serve(r.grpcLn); err != nil {
			r.log.Debug("grpc server stopped", "err", err)
		}
	}()

	r.httpServer = &http.Server{Handler: r.httpHandler()}
	go func() {
		if err := r.httpServer.Serve(r.httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			r.log.Warn("http server error", "err", err)
		}
	}()

	r.log.Info("master started",
		"master_id", r.cfg.MasterID, "grpc_listen", r.grpcLn.Addr().String(),
		"grpc_advertise", r.cfg.GrpcAdvertise, "http_listen", r.httpLn.Addr().String(),
		"http_advertise", r.cfg.HTTPAdvertise, "lock_id", r.lockID())

	err = r.elector.Run(ctx, election.Callbacks{OnElected: r.onElected, OnRevoked: r.onRevoked})

	// 优雅关闭：先停 HTTP，再停 gRPC
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if r.httpServer != nil {
		_ = r.httpServer.Shutdown(shutdownCtx)
	}
	if r.grpcServer != nil {
		done := make(chan struct{})
		go func() { r.grpcServer.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			r.grpcServer.Stop()
		}
	}
	r.clients.Close()
	return err
}

func (r *Runtime) lockID() int64 {
	if r.cfg.LockID != 0 {
		return r.cfg.LockID
	}
	return election.DefaultLockID
}

// IsLeader 返回当前是否持有租约（Active）。
func (r *Runtime) IsLeader() bool { return r.elector.IsLeader() }

// Token 返回当前 Fencing Token（非 Leader 时为 0）。
func (r *Runtime) Token() int64 { return r.elector.Token() }

// AdvertiseAddrs 返回实际对外广播的 gRPC / HTTP 地址（监听 :0 时由 Run 回填）。
func (r *Runtime) AdvertiseAddrs() (grpcAddr, httpAddr string) {
	r.termMu.RLock()
	defer r.termMu.RUnlock()
	return r.cfg.GrpcAdvertise, r.cfg.HTTPAdvertise
}

func (r *Runtime) currentTerm() *termState {
	r.termMu.RLock()
	defer r.termMu.RUnlock()
	return r.term
}

func (r *Runtime) onLockChange(isLeader bool, token int64) {
	if isLeader {
		r.metrics.IsLeader.Set(1)
		r.metrics.FencingToken.Set(float64(token))
	} else {
		r.metrics.IsLeader.Set(0)
		r.metrics.FencingToken.Set(0)
	}
}

// onFenced 在任意写路径发现 Fencing Token 过期时调用：立即退出 Active。
func (r *Runtime) onFenced(reason string) {
	r.log.Warn("fencing rejection observed, requesting step down", "reason", reason)
	r.elector.Revoke(reason)
}

// onElected 在抢锁成功且 leader_epoch 已推进后调用：启动本任期的所有 goroutine。
func (r *Runtime) onElected(termCtx context.Context, token int64) {
	ctx, cancel := context.WithCancel(termCtx)

	sched := scheduler.New(r.store, r.cache, r.clients, r.metrics, r.log, scheduler.Config{
		QueueCapacity:   r.cfg.QueueCapacity,
		DispatchWorkers: r.cfg.DispatchWorkers,
		DispatchTimeout: r.cfg.DispatchTimeout,
		NoWorkerBackoff: r.cfg.NoWorkerBackoff,
		RetryBackoff:    r.cfg.RetryBackoff,
		WorkerTimeout:   r.cfg.WorkerTimeout,
	}, scheduler.Hooks{
		Token:    r.Token,
		OnFenced: r.onFenced,
	})
	rm := recovery.New(r.store, r.metrics, r.log, r.Token, sched)
	det := detector.New(r.store, r.cache, r.metrics, r.log, detector.Config{
		Interval:      r.cfg.DetectorInterval,
		WorkerTimeout: r.cfg.WorkerTimeout,
	}, r.Token, r.onFenced, sched)

	ts := &termState{token: token, ctx: ctx, cancel: cancel, sched: sched, done: make(chan struct{})}
	r.termMu.Lock()
	r.term = ts
	r.termMu.Unlock()

	r.log.Info("became active master", "master_id", r.cfg.MasterID, "token", token)

	run := func(fn func()) {
		ts.wg.Add(1)
		go func() {
			defer ts.wg.Done()
			fn()
		}()
	}

	// 1. 调度器（DispatchWorkers 个下发协程）
	run(func() { sched.Run(ctx) })
	// 2. 故障检测器
	run(func() { det.Run(ctx) })
	// 3. 周期对账（事件驱动链路的兜底）
	run(func() { rm.ReconcileLoop(ctx, r.cfg.ReconcileInterval) })
	// 4. Leader 地址广播（Redis，TTL 自动过期）
	run(func() { r.advertiseLoop(ctx, token) })
	// 5. Cron 触发器
	if !r.cfg.DisableCron {
		run(func() { r.cronLoop(ctx, sched) })
	}
	// 6. 启动恢复：扫描 PENDING 任务结合 dag_edge 重算入度重建队列
	if !r.cfg.DisableInitialRecover {
		run(func() { r.initialRecover(ctx, rm) })
	}

	go func() {
		ts.wg.Wait()
		close(ts.done)
	}()
}

// onRevoked 在租约丢失后调用：等待本任期所有 goroutine 退出，保证同一进程不会新旧任期并行。
func (r *Runtime) onRevoked() {
	r.termMu.Lock()
	ts := r.term
	r.term = nil
	r.termMu.Unlock()
	if ts != nil {
		ts.cancel()
		<-ts.done
	}
	clearCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = r.cache.ClearLeader(clearCtx, r.cfg.MasterID)
	r.log.Info("stopped active master runtime", "master_id", r.cfg.MasterID)
}

// initialRecover 启动恢复（带重试，直到成功或任期结束）。
func (r *Runtime) initialRecover(ctx context.Context, rm *recovery.Manager) {
	backoff := 200 * time.Millisecond
	for {
		stats, err := rm.Run(ctx)
		if err == nil {
			r.log.Info("startup recovery finished",
				"ready_enqueued", stats.ReadyEnqueued, "retries_rescued", stats.RetriesRescued,
				"instances_done", stats.InstancesDone, "instances_failed", stats.InstancesFailed)
			return
		}
		if ctx.Err() != nil || errors.Is(err, store.ErrFenced) {
			return
		}
		r.log.Warn("startup recovery failed, retrying", "err", err)
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
}

// advertiseLoop 周期性把 Active Master 信息写入 Redis（TTL = LeaderTTL）。
func (r *Runtime) advertiseLoop(ctx context.Context, token int64) {
	ttl := r.cfg.LeaderTTL
	interval := ttl / 3
	if interval < 500*time.Millisecond {
		interval = 500 * time.Millisecond
	}
	publish := func() {
		info := cache.LeaderInfo{
			MasterID:  r.cfg.MasterID,
			GrpcAddr:  r.cfg.GrpcAdvertise,
			HTTPAddr:  r.cfg.HTTPAdvertise,
			Token:     token,
			Timestamp: time.Now().UnixMilli(),
		}
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := r.cache.SetLeader(pctx, info); err != nil {
			r.log.Debug("publish leader info to redis failed", "err", err)
		}
	}
	publish()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			publish()
		}
	}
}

// cronLoop 装载并周期重载 Cron 触发器（job_def 更新后最多 CronReloadInterval 生效）。
func (r *Runtime) cronLoop(ctx context.Context, sched *scheduler.Scheduler) {
	load := func() *cron.Cron {
		c := cron.New()
		jobs, err := r.store.ListEnabledCronJobs(ctx)
		if err != nil {
			if ctx.Err() == nil {
				r.log.Warn("load cron jobs failed", "err", err)
			}
			return c
		}
		for _, j := range jobs {
			if j.CronExpr == nil || *j.CronExpr == "" {
				continue
			}
			jobID := j.ID
			expr := *j.CronExpr
			if _, err := c.AddFunc(expr, func() { r.triggerFromCron(ctx, sched, jobID) }); err != nil {
				r.log.Warn("invalid cron expression, skipped", "job_id", jobID, "cron", expr, "err", err)
			}
		}
		c.Start()
		r.log.Info("cron jobs loaded", "count", len(jobs))
		return c
	}

	current := load()
	defer current.Stop()
	ticker := time.NewTicker(r.cfg.CronReloadInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			old := current
			current = load()
			old.Stop()
		}
	}
}

func (r *Runtime) triggerFromCron(ctx context.Context, sched *scheduler.Scheduler, jobID int64) {
	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	instanceID, err := sched.TriggerJob(callCtx, jobID, "CRON")
	if err != nil {
		if errors.Is(err, scheduler.ErrNotLeader) || errors.Is(err, context.Canceled) {
			return
		}
		r.log.Warn("cron trigger failed", "job_id", jobID, "err", err)
		return
	}
	r.log.Info("cron triggered job", "job_id", jobID, "instance_id", instanceID)
}

// ---------------------------------------------------------------------------
// gRPC MasterService 实现
// ---------------------------------------------------------------------------

type masterGRPC struct {
	pb.UnimplementedMasterServiceServer
	r *Runtime
}

// ReportTask 只在 Active Master 上处理；Standby 返回 FailedPrecondition("not leader")，
// Worker 的 Reporter 会收到错误并切换下一个 Master 地址重试。
func (g *masterGRPC) ReportTask(ctx context.Context, req *pb.ReportTaskRequest) (*pb.ReportTaskResponse, error) {
	ts := g.r.currentTerm()
	if ts == nil {
		return nil, status.Error(codes.FailedPrecondition, "not leader")
	}
	callCtx, cancel := context.WithTimeout(ts.ctx, 10*time.Second)
	defer cancel()
	return ts.sched.HandleReport(callCtx, req), nil
}

// GetLeader 返回本节点是否 Leader 以及已知的 Leader 地址（帮助 Worker/Console 发现）。
func (g *masterGRPC) GetLeader(ctx context.Context, _ *pb.GetLeaderRequest) (*pb.GetLeaderResponse, error) {
	resp := &pb.GetLeaderResponse{
		IsLeader:     g.r.IsLeader(),
		MasterId:     g.r.cfg.MasterID,
		FencingToken: g.r.Token(),
	}
	if resp.IsLeader {
		resp.LeaderGrpcAddr = g.r.cfg.GrpcAdvertise
		resp.LeaderHttpAddr = g.r.cfg.HTTPAdvertise
		return resp, nil
	}
	if li, err := g.r.cache.GetLeader(ctx); err == nil && li != nil {
		resp.LeaderGrpcAddr = li.GrpcAddr
		resp.LeaderHttpAddr = li.HTTPAddr
	}
	return resp, nil
}
