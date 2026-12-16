// Package runner 实现 Worker 侧的任务执行器。
//
// 核心设计：任务以独立子进程运行（exec.Command + Setpgid），执行超时或收到 Cancel 时
// 用 SIGKILL 杀死整个进程组。Go 的 goroutine 无法从外部强制终止，协程内死循环/阻塞
// 调用不会响应 context 取消，所以必须用进程隔离兜底。
package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"time"
)

// Task 是执行器需要的最小任务信息（来自 DispatchRequest）。
type Task struct {
	ExecutionID    string
	InstanceID     int64
	NodeName       string
	Command        string
	Args           []string
	TimeoutSeconds int
	RetryCount     int
}

// Result 是一次执行的最终结果（由 Worker 上报给 Master）。
type Result struct {
	ExecutionID string
	InstanceID  int64
	NodeName    string
	Status      string // SUCCESS / FAILED / TIMEOUT
	Message     string
	Logs        string
	ExitCode    int
	StartedAt   time.Time
	FinishedAt  time.Time
}

// Callbacks 是执行器回调（由 Worker 运行时注入：上报 RUNNING / 最终结果 / 刷新心跳）。
type Callbacks struct {
	// OnStart 在任务开始执行前调用（异步上报 RUNNING 用）。abort 用于在服务端明确拒绝
	// RUNNING 上报（如任务已被回滚为 PENDING）时中止本地进程。
	OnStart func(task Task, abort func(reason string))
	// OnFinish 在任务结束（成功/失败/超时/取消）后调用；会被重复调用（重复下发时补发上报）。
	OnFinish func(res *Result)
}

// SubmitResult 是 Submit 的返回值。
type SubmitResult struct {
	Accepted  bool
	Duplicate bool
	Reason    string
}

type runningEntry struct {
	task      Task
	cancelFn  func(reason string)
	startedAt time.Time
}

type finishedEntry struct {
	res *Result
	at  time.Time
}

// Runner 是并发受控的子进程任务执行器。
type Runner struct {
	workDir        string
	maxConcurrency int
	maxLogBytes    int
	finishedTTL    time.Duration
	log            *slog.Logger
	callbacks      Callbacks

	mu       sync.Mutex
	running  map[string]*runningEntry
	finished map[string]*finishedEntry
	sem      chan struct{}
	wg       sync.WaitGroup
}

// Config 是 Runner 配置。
type Config struct {
	WorkDir        string
	MaxConcurrency int
	MaxLogBytes    int
	FinishedTTL    time.Duration
}

// New 创建 Runner。
func New(cfg Config, log *slog.Logger, callbacks Callbacks) *Runner {
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = 4
	}
	if cfg.MaxLogBytes <= 0 {
		cfg.MaxLogBytes = 64 * 1024
	}
	if cfg.FinishedTTL <= 0 {
		cfg.FinishedTTL = 10 * time.Minute
	}
	if log == nil {
		log = slog.Default()
	}
	if cfg.WorkDir != "" {
		if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
			log.Warn("create work dir failed; tasks may fail to start", "work_dir", cfg.WorkDir, "err", err)
		}
	}
	return &Runner{
		workDir:        cfg.WorkDir,
		maxConcurrency: cfg.MaxConcurrency,
		maxLogBytes:    cfg.MaxLogBytes,
		finishedTTL:    cfg.FinishedTTL,
		log:            log.With("module", "runner"),
		callbacks:      callbacks,
		running:        make(map[string]*runningEntry),
		finished:       make(map[string]*finishedEntry),
		sem:            make(chan struct{}, cfg.MaxConcurrency),
	}
}

// SetCallbacks 注入回调（Runner 构造早于 Worker 运行时时使用）。
func (r *Runner) SetCallbacks(cb Callbacks) {
	r.mu.Lock()
	r.callbacks = cb
	r.mu.Unlock()
}

// Submit 尝试接收一个任务。去重规则（单 Worker 进程内）：
//   - 正在执行中的同一 ExecutionID → Duplicate=true（拒绝重复执行）
//   - 最近已执行完成的同一 ExecutionID → Duplicate=true，并异步重发一次结果上报（补发机制）
//   - 并发已满 → Accepted=false, Duplicate=false（Master 会回滚后重试）
func (r *Runner) Submit(task Task) SubmitResult {
	if task.ExecutionID == "" || task.Command == "" {
		return SubmitResult{Accepted: false, Reason: "invalid task: execution_id and command are required"}
	}
	if task.TimeoutSeconds <= 0 {
		task.TimeoutSeconds = 60
	}

	r.mu.Lock()
	if _, ok := r.running[task.ExecutionID]; ok {
		r.mu.Unlock()
		return SubmitResult{Accepted: false, Duplicate: true, Reason: "duplicate: execution already running on this worker"}
	}
	if fin, ok := r.finished[task.ExecutionID]; ok && time.Since(fin.at) < r.finishedTTL {
		cb := r.callbacks.OnFinish
		res := fin.res
		r.mu.Unlock()
		// 补发最终结果：覆盖“上次上报丢失 / Master 切换后重发 Dispatch”的场景
		if cb != nil {
			go cb(res)
		}
		return SubmitResult{Accepted: false, Duplicate: true, Reason: "duplicate: execution already finished on this worker, result will be re-reported"}
	}
	select {
	case r.sem <- struct{}{}:
		// 占位成功
	default:
		r.mu.Unlock()
		return SubmitResult{Accepted: false, Reason: "at_capacity: max_concurrency reached"}
	}
	entry := &runningEntry{task: task, startedAt: time.Now()}
	r.running[task.ExecutionID] = entry
	cb := r.callbacks
	r.wg.Add(1)
	r.mu.Unlock()

	go r.execute(task, entry, cb)
	return SubmitResult{Accepted: true, Reason: "accepted"}
}

// IsKnown 判断该 ExecutionID 是否正在执行或刚在本 Worker 完成（本地去重范围）。
func (r *Runner) IsKnown(execID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.running[execID]; ok {
		return true
	}
	if f, ok := r.finished[execID]; ok && time.Since(f.at) < r.finishedTTL {
		return true
	}
	return false
}

// Cancel 请求中止正在执行的 task（杀死子进程组）。幂等。
func (r *Runner) Cancel(execID, reason string) bool {
	r.mu.Lock()
	entry, ok := r.running[execID]
	r.mu.Unlock()
	if !ok {
		return false
	}
	if entry.cancelFn != nil {
		entry.cancelFn(reason)
	}
	return true
}

// Active 返回当前执行中的任务数。
func (r *Runner) Active() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.running)
}

// MaxConcurrency 返回并发上限。
func (r *Runner) MaxConcurrency() int { return r.maxConcurrency }

// Shutdown 取消全部运行中任务并等待其退出（最多等到 ctx 结束）。
func (r *Runner) Shutdown(ctx context.Context, reason string) {
	r.mu.Lock()
	for _, e := range r.running {
		if e.cancelFn != nil {
			e.cancelFn(reason)
		}
	}
	r.mu.Unlock()
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (r *Runner) execute(task Task, entry *runningEntry, cb Callbacks) {
	defer r.wg.Done()

	cancelCh := make(chan string, 2)
	var cancelOnce sync.Once
	entry.cancelFn = func(reason string) {
		cancelOnce.Do(func() {
			select {
			case cancelCh <- reason:
			default:
			}
		})
	}
	// 注意：cancelFn 在锁外被写入可能与 Cancel 读并发；这里通过 Runner.mu 保护写入。
	r.mu.Lock()
	entry.cancelFn = func(reason string) {
		cancelOnce.Do(func() {
			select {
			case cancelCh <- reason:
			default:
			}
		})
	}
	r.mu.Unlock()

	started := time.Now().UTC()
	logBuf := newLimitedBuffer(r.maxLogBytes)

	timeout := time.Duration(task.TimeoutSeconds) * time.Second
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	cmd := exec.Command(task.Command, task.Args...)
	if r.workDir != "" {
		cmd.Dir = r.workDir
	}
	cmd.Stdout = logBuf
	cmd.Stderr = logBuf
	cmd.Env = os.Environ()
	setProcGroup(cmd) // 独立进程组：Setpgid=true

	abort := func(reason string) { entry.cancelFn(reason) }
	if cb.OnStart != nil {
		cb.OnStart(task, abort)
	}

	var (
		status   string
		message  string
		exitCode int
	)

	if err := cmd.Start(); err != nil {
		status = "FAILED"
		message = fmt.Sprintf("failed to start process: %v", err)
		exitCode = -1
	} else {
		// 进程已启动：持有 pid，后续超时/取消时 kill 整个进程组
		r.log.Info("task process started", "execution_id", task.ExecutionID, "node", task.NodeName,
			"pid", cmd.Process.Pid, "timeout_seconds", task.TimeoutSeconds, "retry_count", task.RetryCount)
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()

		select {
		case err := <-done:
			if err == nil {
				status = "SUCCESS"
				exitCode = 0
			} else {
				status = "FAILED"
				message = err.Error()
				exitCode = exitCodeOf(err)
			}
		case <-timer.C:
			// 超时：SIGKILL 整个进程组（包括任务的孙子进程），然后等待回收
			killProcessGroup(cmd)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				r.log.Warn("wait after SIGKILL timed out", "execution_id", task.ExecutionID)
			}
			status = "TIMEOUT"
			message = fmt.Sprintf("task timed out after %ds; process group killed by SIGKILL", task.TimeoutSeconds)
			exitCode = -1
			r.log.Warn("task timed out, process group killed", "execution_id", task.ExecutionID,
				"node", task.NodeName, "pid", cmd.Process.Pid, "timeout_seconds", task.TimeoutSeconds)
		case reason := <-cancelCh:
			// Master 主动取消（任务超时已由 Master 判定 / 实例失败级联取消）
			killProcessGroup(cmd)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				r.log.Warn("wait after cancel-kill timed out", "execution_id", task.ExecutionID)
			}
			status = "FAILED"
			message = "canceled by master: " + reason
			exitCode = -1
			r.log.Info("task canceled, process group killed", "execution_id", task.ExecutionID,
				"node", task.NodeName, "reason", reason)
		}
	}

	finished := time.Now().UTC()
	res := &Result{
		ExecutionID: task.ExecutionID,
		InstanceID:  task.InstanceID,
		NodeName:    task.NodeName,
		Status:      status,
		Message:     message,
		Logs:        logBuf.String(),
		ExitCode:    exitCode,
		StartedAt:   started,
		FinishedAt:  finished,
	}

	// 清理运行态 + 释放并发名额 + 记录已完成（供重复下发去重/补发上报）
	r.mu.Lock()
	delete(r.running, task.ExecutionID)
	<-r.sem
	r.gcFinishedLocked()
	r.finished[task.ExecutionID] = &finishedEntry{res: res, at: time.Now()}
	r.mu.Unlock()

	r.log.Info("task finished", "execution_id", task.ExecutionID, "node", task.NodeName,
		"status", status, "exit_code", exitCode, "duration_ms", finished.Sub(started).Milliseconds())

	if cb.OnFinish != nil {
		cb.OnFinish(res)
	}
}

// gcFinishedLocked 清理过期的已完成记录（调用方持锁）。
func (r *Runner) gcFinishedLocked() {
	now := time.Now()
	for id, e := range r.finished {
		if now.Sub(e.at) > r.finishedTTL {
			delete(r.finished, id)
		}
	}
	// 额外上限保护：最多保留 2048 条
	for len(r.finished) > 2048 {
		var oldestID string
		var oldest time.Time
		for id, e := range r.finished {
			if oldestID == "" || e.at.Before(oldest) {
				oldestID, oldest = id, e.at
			}
		}
		delete(r.finished, oldestID)
	}
}

func exitCodeOf(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}
