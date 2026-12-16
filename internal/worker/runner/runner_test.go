//go:build unix

package runner

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestRunner(t *testing.T, maxConc int, cb Callbacks) *Runner {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := New(Config{
		WorkDir:        t.TempDir(),
		MaxConcurrency: maxConc,
		MaxLogBytes:    4096,
		FinishedTTL:    time.Minute,
	}, log, cb)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		r.Shutdown(ctx, "test cleanup")
	})
	return r
}

func waitResult(t *testing.T, ch <-chan *Result, d time.Duration) *Result {
	t.Helper()
	select {
	case res := <-ch:
		return res
	case <-time.After(d):
		t.Fatalf("timed out waiting for task result after %s", d)
		return nil
	}
}

func waitSignal(t *testing.T, ch <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("timed out waiting for %s after %s", what, d)
	}
}

func TestRunnerSuccessAndLogs(t *testing.T) {
	results := make(chan *Result, 4)
	started := make(chan struct{}, 1)
	r := newTestRunner(t, 1, Callbacks{
		OnStart:  func(task Task, _ func(string)) { started <- struct{}{} },
		OnFinish: func(res *Result) { results <- res },
	})
	sub := r.Submit(Task{
		ExecutionID:    "exec-success",
		NodeName:       "echo",
		Command:        "/bin/sh",
		Args:           []string{"-c", "echo hello-out; echo hello-err >&2; exit 0"},
		TimeoutSeconds: 5,
	})
	if !sub.Accepted || sub.Duplicate {
		t.Fatalf("Submit = %+v, want accepted", sub)
	}
	waitSignal(t, started, 2*time.Second, "OnStart")
	res := waitResult(t, results, 5*time.Second)
	if res.Status != "SUCCESS" || res.ExitCode != 0 {
		t.Fatalf("result = status %s exit %d msg %q, want SUCCESS/0", res.Status, res.ExitCode, res.Message)
	}
	if !strings.Contains(res.Logs, "hello-out") || !strings.Contains(res.Logs, "hello-err") {
		t.Fatalf("logs missing stdout/stderr: %q", res.Logs)
	}
	if res.StartedAt.IsZero() || res.FinishedAt.Before(res.StartedAt) || res.InstanceID != 0 {
		t.Fatalf("unexpected timestamps: %+v", res)
	}
	if res.ExecutionID != "exec-success" || res.NodeName != "echo" {
		t.Fatalf("result identity mismatch: %+v", res)
	}
}

func TestRunnerFailureExitCode(t *testing.T) {
	results := make(chan *Result, 1)
	r := newTestRunner(t, 1, Callbacks{OnFinish: func(res *Result) { results <- res }})
	if !r.Submit(Task{ExecutionID: "exec-fail", Command: "/bin/sh", Args: []string{"-c", "echo boom >&2; exit 7"}, TimeoutSeconds: 5}).Accepted {
		t.Fatal("submit failed")
	}
	res := waitResult(t, results, 5*time.Second)
	if res.Status != "FAILED" {
		t.Fatalf("status = %s, want FAILED", res.Status)
	}
	if res.ExitCode != 7 {
		t.Fatalf("ExitCode = %d, want 7", res.ExitCode)
	}
	if !strings.Contains(res.Logs, "boom") {
		t.Fatalf("logs = %q, want to contain boom", res.Logs)
	}
}

func TestRunnerStartFailure(t *testing.T) {
	results := make(chan *Result, 1)
	r := newTestRunner(t, 1, Callbacks{OnFinish: func(res *Result) { results <- res }})
	if !r.Submit(Task{ExecutionID: "exec-noent", Command: "/definitely/not/exist-binary", TimeoutSeconds: 5}).Accepted {
		t.Fatal("submit failed")
	}
	res := waitResult(t, results, 5*time.Second)
	if res.Status != "FAILED" || res.ExitCode != -1 {
		t.Fatalf("result = %s/%d, want FAILED/-1", res.Status, res.ExitCode)
	}
	if !strings.Contains(res.Message, "failed to start process") {
		t.Fatalf("message = %q, want 'failed to start process'", res.Message)
	}
}

// processDead 判断进程是否已终止（不存活或已是僵尸）。
func processDead(pid int) bool {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return true // 进程不存在
	}
	// /proc/<pid>/stat: pid (comm) state ...
	i := strings.LastIndex(string(data), ")")
	if i < 0 || i+2 >= len(data) {
		return false
	}
	state := string(data[i+2])
	return state == "Z" || state == "X"
}

func TestRunnerTimeoutKillsProcessGroup(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "grandchild.pid")
	results := make(chan *Result, 1)
	r := newTestRunner(t, 1, Callbacks{OnFinish: func(res *Result) { results <- res }})
	script := fmt.Sprintf("sleep 30 & echo $! > %s; wait", pidFile)
	if !r.Submit(Task{ExecutionID: "exec-timeout", Command: "/bin/sh", Args: []string{"-c", script}, TimeoutSeconds: 1}).Accepted {
		t.Fatal("submit failed")
	}
	res := waitResult(t, results, 8*time.Second)
	if res.Status != "TIMEOUT" {
		t.Fatalf("status = %s, want TIMEOUT", res.Status)
	}
	if res.ExitCode != -1 || !strings.Contains(res.Message, "timed out") {
		t.Fatalf("unexpected timeout result: exit=%d msg=%q", res.ExitCode, res.Message)
	}
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read grandchild pid file: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid grandchild pid %q", string(raw))
	}
	// 孙子进程（sleep 30）与 sh 同属一个进程组，必须被 SIGKILL 一并杀掉。
	deadline := time.Now().Add(3 * time.Second)
	for !processDead(pid) {
		if time.Now().After(deadline) {
			t.Fatalf("grandchild pid %d is still alive after process-group SIGKILL", pid)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestRunnerCancel(t *testing.T) {
	results := make(chan *Result, 1)
	started := make(chan struct{}, 1)
	r := newTestRunner(t, 1, Callbacks{
		OnStart:  func(task Task, _ func(string)) { started <- struct{}{} },
		OnFinish: func(res *Result) { results <- res },
	})
	if !r.Submit(Task{ExecutionID: "exec-cancel", Command: "/bin/sh", Args: []string{"-c", "echo begin; sleep 30"}, TimeoutSeconds: 20}).Accepted {
		t.Fatal("submit failed")
	}
	waitSignal(t, started, 2*time.Second, "OnStart")
	time.Sleep(150 * time.Millisecond) // 让进程真正启动
	if !r.Cancel("exec-cancel", "unit-test cancel") {
		t.Fatal("Cancel returned false for running task")
	}
	begin := time.Now()
	res := waitResult(t, results, 5*time.Second)
	if res.Status != "FAILED" || !strings.Contains(res.Message, "canceled") {
		t.Fatalf("result = %s %q, want FAILED canceled", res.Status, res.Message)
	}
	if time.Since(begin) > 3*time.Second {
		t.Fatalf("cancel took too long: %s", time.Since(begin))
	}
	if r.Cancel("exec-unknown", "x") {
		t.Fatal("Cancel(unknown) should return false")
	}
}

func TestRunnerDuplicateRunningAndCapacity(t *testing.T) {
	results := make(chan *Result, 4)
	started := make(chan struct{}, 4)
	r := newTestRunner(t, 1, Callbacks{
		OnStart:  func(task Task, _ func(string)) { started <- struct{}{} },
		OnFinish: func(res *Result) { results <- res },
	})
	long := Task{ExecutionID: "exec-long", Command: "/bin/sh", Args: []string{"-c", "sleep 30"}, TimeoutSeconds: 20}
	if sub := r.Submit(long); !sub.Accepted {
		t.Fatalf("first submit = %+v", sub)
	}
	waitSignal(t, started, 2*time.Second, "first start")

	// 同一 ExecutionID 正在执行 → Duplicate（不重复执行）
	if sub := r.Submit(long); sub.Accepted || !sub.Duplicate {
		t.Fatalf("duplicate submit while running = %+v, want Duplicate", sub)
	}
	if !r.IsKnown("exec-long") {
		t.Fatal("running task should be known")
	}
	// 并发已满：不同 ExecutionID → at_capacity
	other := Task{ExecutionID: "exec-other", Command: "/bin/sh", Args: []string{"-c", "echo hi"}, TimeoutSeconds: 5}
	if sub := r.Submit(other); sub.Accepted || sub.Duplicate || !strings.Contains(sub.Reason, "at_capacity") {
		t.Fatalf("submit at capacity = %+v, want at_capacity", sub)
	}
	if r.Active() != 1 || r.MaxConcurrency() != 1 {
		t.Fatalf("Active/Max = %d/%d, want 1/1", r.Active(), r.MaxConcurrency())
	}
	r.Cancel("exec-long", "done testing")
	res := waitResult(t, results, 5*time.Second)
	if res.ExecutionID != "exec-long" {
		t.Fatalf("unexpected result %+v", res)
	}
	// 释放名额后另一个任务可执行
	deadline := time.Now().Add(2 * time.Second)
	for {
		if sub := r.Submit(other); sub.Accepted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("submit(other) still rejected after capacity released")
		}
		time.Sleep(20 * time.Millisecond)
	}
	res2 := waitResult(t, results, 5*time.Second)
	if res2.ExecutionID != "exec-other" || res2.Status != "SUCCESS" {
		t.Fatalf("other result = %+v, want SUCCESS", res2)
	}
}

func TestRunnerDuplicateFinishedReplaysResult(t *testing.T) {
	var finishCount atomic.Int32
	done := make(chan struct{}, 4)
	r := newTestRunner(t, 1, Callbacks{OnFinish: func(res *Result) {
		finishCount.Add(1)
		done <- struct{}{}
	}})
	task := Task{ExecutionID: "exec-replay", Command: "/bin/sh", Args: []string{"-c", "echo once"}, TimeoutSeconds: 5}
	if !r.Submit(task).Accepted {
		t.Fatal("submit failed")
	}
	waitSignal(t, done, 5*time.Second, "first finish")
	if finishCount.Load() != 1 {
		t.Fatalf("finishCount = %d, want 1", finishCount.Load())
	}
	if !r.IsKnown("exec-replay") {
		t.Fatal("finished task should still be known within TTL")
	}
	// 重复下发：不重新执行，但补发一次结果上报
	sub := r.Submit(task)
	if sub.Accepted || !sub.Duplicate {
		t.Fatalf("duplicate submit after finish = %+v, want Duplicate", sub)
	}
	waitSignal(t, done, 3*time.Second, "replayed finish")
	if finishCount.Load() != 2 {
		t.Fatalf("finishCount = %d, want 2 after replay", finishCount.Load())
	}
}

func TestRunnerShutdownCancelsRunning(t *testing.T) {
	var mu sync.Mutex
	var got *Result
	finished := make(chan struct{}, 1)
	started := make(chan struct{}, 1)
	r := newTestRunner(t, 1, Callbacks{
		OnStart: func(task Task, _ func(string)) { started <- struct{}{} },
		OnFinish: func(res *Result) {
			mu.Lock()
			got = res
			mu.Unlock()
			finished <- struct{}{}
		},
	})
	if !r.Submit(Task{ExecutionID: "exec-shutdown", Command: "/bin/sh", Args: []string{"-c", "sleep 30"}, TimeoutSeconds: 20}).Accepted {
		t.Fatal("submit failed")
	}
	waitSignal(t, started, 2*time.Second, "start")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r.Shutdown(ctx, "worker shutting down")
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("OnFinish not called after Shutdown")
	}
	mu.Lock()
	defer mu.Unlock()
	if got == nil || got.Status != "FAILED" || !strings.Contains(got.Message, "shutting down") {
		t.Fatalf("result after shutdown = %+v", got)
	}
	if r.Active() != 0 {
		t.Fatalf("Active after shutdown = %d, want 0", r.Active())
	}
}
