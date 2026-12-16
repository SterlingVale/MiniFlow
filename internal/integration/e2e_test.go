package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"miniflow/internal/cache"
	"miniflow/internal/console"
	"miniflow/internal/master"
	"miniflow/internal/metrics"
	"miniflow/internal/store"
	"miniflow/internal/worker"
)

const testLockID = int64(0x4D465445) // 集成测试专用选主锁 ID，避免与真实集群冲突

type masterHandle struct {
	rt       *master.Runtime
	grpcAddr string
	httpAddr string
	cancel   context.CancelFunc
	done     chan error
	err      error
	once     sync.Once
}

func (h *masterHandle) stop() {
	h.once.Do(func() {
		h.cancel()
		select {
		case h.err = <-h.done:
		case <-time.After(8 * time.Second):
		}
		close(h.done)
	})
}

func startTestMaster(t *testing.T, st *store.Store, c *cache.Client, id string, workerTimeout time.Duration) *masterHandle {
	t.Helper()
	grpcAddr := freeAddr(t)
	httpAddr := freeAddr(t)
	cfg := master.Config{
		DSN:                   testDSN(t),
		MasterID:              id,
		GrpcListen:            grpcAddr,
		GrpcAdvertise:         grpcAddr,
		HTTPListen:            httpAddr,
		HTTPAdvertise:         httpAddr,
		LockID:                testLockID,
		ElectionRetryInterval: 100 * time.Millisecond,
		KeepaliveInterval:     300 * time.Millisecond,
		LeaderTTL:             2 * time.Second,
		DetectorInterval:      250 * time.Millisecond,
		WorkerTimeout:         workerTimeout,
		DispatchWorkers:       4,
		DispatchTimeout:       time.Second,
		NoWorkerBackoff:       50 * time.Millisecond,
		RetryBackoff:          50 * time.Millisecond,
		QueueCapacity:         1000,
		ReconcileInterval:     400 * time.Millisecond,
		CronReloadInterval:    500 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	rt := master.New(cfg, st, c, metrics.NewMasterMetrics(), quietLogger())
	h := &masterHandle{rt: rt, grpcAddr: grpcAddr, httpAddr: httpAddr, cancel: cancel, done: make(chan error, 1)}
	go func() { h.done <- rt.Run(ctx) }()
	t.Cleanup(h.stop)
	return h
}

type workerHandle struct {
	rt       *worker.Runtime
	grpcAddr string
	cancel   context.CancelFunc
	done     chan error
	err      error
	once     sync.Once
}

func (h *workerHandle) stop() {
	h.once.Do(func() {
		h.cancel()
		select {
		case h.err = <-h.done:
		case <-time.After(8 * time.Second):
		}
		close(h.done)
	})
}

func startTestWorker(t *testing.T, st *store.Store, c *cache.Client, workerID, masterGRPC string, maxConc int, hbInterval, hbTTL time.Duration) *workerHandle {
	t.Helper()
	grpcAddr := freeAddr(t)
	metricsAddr := freeAddr(t)
	cfg := worker.Config{
		WorkerID:          workerID,
		Hostname:          workerID,
		AdvertiseAddr:     grpcAddr,
		GrpcListen:        grpcAddr,
		MetricsListen:     metricsAddr,
		MasterAddrs:       []string{masterGRPC},
		MaxConcurrency:    maxConc,
		HeartbeatInterval: hbInterval,
		HeartbeatTTL:      hbTTL,
		WorkDir:           t.TempDir(),
		MaxLogBytes:       8192,
	}
	ctx, cancel := context.WithCancel(context.Background())
	rt := worker.New(cfg, st, c, metrics.NewWorkerMetrics(), quietLogger())
	h := &workerHandle{rt: rt, grpcAddr: grpcAddr, cancel: cancel, done: make(chan error, 1)}
	go func() { h.done <- rt.Run(ctx) }()
	t.Cleanup(h.stop)
	return h
}

func httpCall(t *testing.T, method, url string, body any) (int, []byte, http.Header) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data, resp.Header
}

type leaderInfoResp struct {
	IsLeader     bool   `json:"is_leader"`
	MasterID     string `json:"master_id"`
	FencingToken int64  `json:"fencing_token"`
	GrpcAddr     string `json:"grpc_addr"`
	HTTPAddr     string `json:"http_addr"`
}

func getLeaderInfo(h *masterHandle) (leaderInfoResp, error) {
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + h.httpAddr + "/internal/leader")
	if err != nil {
		return leaderInfoResp{}, err
	}
	defer resp.Body.Close()
	var out leaderInfoResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return leaderInfoResp{}, err
	}
	return out, nil
}

func waitMasterLeader(t *testing.T, h *masterHandle, want bool, timeout time.Duration) leaderInfoResp {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last leaderInfoResp
	for time.Now().Before(deadline) {
		info, err := getLeaderInfo(h)
		if err == nil {
			last = info
			if info.IsLeader == want {
				return info
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("master %s did not reach is_leader=%v within %s (last=%+v)", h.httpAddr, want, timeout, last)
	return last
}

func waitWorkerAlive(t *testing.T, st *store.Store, workerID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		w, err := st.GetWorker(ctx, workerID)
		cancel()
		if err == nil && w.Status == store.WorkerAlive && w.LastHeartbeat != nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("worker %s did not register ALIVE within %s", workerID, timeout)
}

// consoleInstanceBody 是 Console GET /api/instances/{id} 的响应结构。
type consoleInstanceBody struct {
	Instance struct {
		ID           int64   `json:"id"`
		JobName      string  `json:"job_name"`
		Status       string  `json:"status"`
		TriggerType  string  `json:"trigger_type"`
		FencingToken int64   `json:"fencing_token"`
		FinishedAt   *string `json:"finished_at"`
	} `json:"instance"`
	Edges []struct {
		From string `json:"from"`
		To   string `json:"to"`
	} `json:"edges"`
	Tasks []struct {
		NodeName    string  `json:"node_name"`
		Status      string  `json:"status"`
		ExecutionID string  `json:"execution_id"`
		WorkerID    *string `json:"worker_id"`
		RetryCount  int     `json:"retry_count"`
	} `json:"tasks"`
}

func waitInstanceSuccessViaConsole(t *testing.T, consoleURL string, instanceID int64, timeout time.Duration) consoleInstanceBody {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last consoleInstanceBody
	var lastStatus int
	for time.Now().Before(deadline) {
		code, raw, _ := httpCall(t, http.MethodGet, fmt.Sprintf("%s/api/instances/%d", consoleURL, instanceID), nil)
		lastStatus = code
		if code == http.StatusOK {
			var body consoleInstanceBody
			if err := json.Unmarshal(raw, &body); err == nil {
				last = body
				if body.Instance.Status == "SUCCESS" {
					return body
				}
				if body.Instance.Status == "FAILED" {
					t.Fatalf("instance %d failed unexpectedly: %+v", instanceID, body)
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("instance %d did not reach SUCCESS within %s (last HTTP %d, body %+v)", instanceID, timeout, lastStatus, last.Tables())
	return last
}

// Tables 仅用于调试输出。
func (c consoleInstanceBody) Tables() string {
	var names []string
	for _, tk := range c.Tasks {
		names = append(names, tk.NodeName+":"+tk.Status)
	}
	return "status=" + c.Instance.Status + " tasks=[" + strings.Join(names, ", ") + "]"
}

// TestE2E_ConsoleDAGTriggerAndFailover 覆盖：
// Console REST → Active Master → Worker 执行 diamond DAG → 结果/日志落库 → Master 宕机切主 → 再次触发成功。
func TestE2E_ConsoleDAGTriggerAndFailover(t *testing.T) {
	st := newTestStore(t)
	c := newTestCache(t)

	m1 := startTestMaster(t, st, c, "m1-e2e", 5*time.Second)
	leader1 := waitMasterLeader(t, m1, true, 10*time.Second)
	if leader1.MasterID != "m1-e2e" || leader1.FencingToken <= 0 {
		t.Fatalf("unexpected leader1 info: %+v", leader1)
	}
	token1 := leader1.FencingToken

	w1 := startTestWorker(t, st, c, "w1", m1.grpcAddr, 4, 200*time.Millisecond, 2*time.Second)
	_ = w1
	waitWorkerAlive(t, st, "w1", 8*time.Second)

	// 第二个 Master 以 Standby 身份等待接管
	m2 := startTestMaster(t, st, c, "m2-e2e", 5*time.Second)
	waitMasterLeader(t, m2, false, 5*time.Second)

	// 确认 Redis 中已有 Leader 广播（Redis 仅加速；丢失也不影响正确性）
	deadline := time.Now().Add(5 * time.Second)
	var li *cache.LeaderInfo
	for time.Now().Before(deadline) {
		if got, err := c.GetLeader(context.Background()); err == nil && got != nil && got.MasterID == "m1-e2e" {
			li = got
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if li == nil {
		t.Fatal("Redis leader broadcast for m1-e2e not observed")
	}

	consoleSrv := httptest.NewServer(console.New(st, c, []string{m1.httpAddr, m2.httpAddr}, quietLogger()).Handler())
	defer consoleSrv.Close()
	consoleURL := consoleSrv.URL

	// 1. 非法 DAG（成环）必须被 Console 拒绝
	badJob := map[string]any{
		"name": "cyclic", "cron_expr": "", "retry_limit": 0, "timeout_seconds": 10, "enabled": true,
		"dag_json": map[string]any{
			"nodes": []map[string]any{{"name": "a", "command": "/bin/sh"}, {"name": "b", "command": "/bin/sh"}},
			"edges": []map[string]string{{"from": "a", "to": "b"}, {"from": "b", "to": "a"}},
		},
	}
	code, raw, _ := httpCall(t, http.MethodPost, consoleURL+"/api/jobs", badJob)
	if code != http.StatusBadRequest || !strings.Contains(string(raw), "存在环") {
		t.Fatalf("create cyclic job: HTTP %d %s, want 400 with 存在环", code, raw)
	}
	// 非法 cron 也必须被拒绝
	badCron := map[string]any{
		"name": "bad-cron", "cron_expr": "not a cron", "retry_limit": 0, "timeout_seconds": 10, "enabled": true,
		"dag_json": map[string]any{"nodes": []map[string]any{{"name": "a", "command": "/bin/sh"}}, "edges": []map[string]string{}},
	}
	if code, raw, _ := httpCall(t, http.MethodPost, consoleURL+"/api/jobs", badCron); code != http.StatusBadRequest {
		t.Fatalf("create bad-cron job: HTTP %d %s, want 400", code, raw)
	}

	// 2. 通过 Console API 创建合法 diamond DAG 任务
	jobBody := map[string]any{
		"name": "diamond-e2e", "cron_expr": "", "retry_limit": 0, "timeout_seconds": 20, "enabled": true,
		"dag_json": map[string]any{
			"nodes": []map[string]any{
				{"name": "extract", "command": "/bin/sh", "args": []string{"-c", "echo extract-ok; sleep 0.3"}},
				{"name": "transform_a", "command": "/bin/sh", "args": []string{"-c", "echo transform_a-ok; sleep 0.3"}},
				{"name": "transform_b", "command": "/bin/sh", "args": []string{"-c", "echo transform_b-ok; sleep 0.3"}},
				{"name": "load", "command": "/bin/sh", "args": []string{"-c", "echo load-ok; sleep 0.3"}},
			},
			"edges": []map[string]string{
				{"from": "extract", "to": "transform_a"},
				{"from": "extract", "to": "transform_b"},
				{"from": "transform_a", "to": "load"},
				{"from": "transform_b", "to": "load"},
			},
		},
	}
	code, raw, _ = httpCall(t, http.MethodPost, consoleURL+"/api/jobs", jobBody)
	if code != http.StatusCreated {
		t.Fatalf("create job: HTTP %d %s, want 201", code, raw)
	}
	var createdJob struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(raw, &createdJob); err != nil || createdJob.ID == 0 {
		t.Fatalf("decode created job: %v %s", err, raw)
	}

	// 3. 通过 Console 触发（Console 内部转发给 Active Master 的 /internal/trigger）
	code, raw, _ = httpCall(t, http.MethodPost, fmt.Sprintf("%s/api/jobs/%d/trigger", consoleURL, createdJob.ID), nil)
	if code != http.StatusOK {
		t.Fatalf("trigger via console: HTTP %d %s, want 200", code, raw)
	}
	var trig struct {
		InstanceID int64 `json:"instance_id"`
	}
	if err := json.Unmarshal(raw, &trig); err != nil || trig.InstanceID == 0 {
		t.Fatalf("decode trigger response: %v %s", err, raw)
	}

	// 4. 轮询实例直至 SUCCESS，验证拓扑执行结果
	inst1 := waitInstanceSuccessViaConsole(t, consoleURL, trig.InstanceID, 20*time.Second)
	if len(inst1.Tasks) != 4 || len(inst1.Edges) != 4 {
		t.Fatalf("instance detail tasks/edges = %d/%d, want 4/4", len(inst1.Tasks), len(inst1.Edges))
	}
	if inst1.Instance.JobName != "diamond-e2e" || inst1.Instance.TriggerType != "MANUAL" || inst1.Instance.FencingToken != token1 {
		t.Fatalf("unexpected instance meta: %+v", inst1.Instance)
	}
	if inst1.Instance.FinishedAt == nil {
		t.Fatal("finished_at not set on SUCCESS instance")
	}
	edgeSet := map[string]bool{}
	taskByNode := map[string]int{}
	for _, e := range inst1.Edges {
		edgeSet[e.From+"->"+e.To] = true
	}
	for _, want := range []string{"extract->transform_a", "extract->transform_b", "transform_a->load", "transform_b->load"} {
		if !edgeSet[want] {
			t.Fatalf("edge %s missing from console response: %+v", want, inst1.Edges)
		}
	}
	for i, tk := range inst1.Tasks {
		taskByNode[tk.NodeName] = i
		if tk.Status != store.TaskSuccess {
			t.Fatalf("task %s status = %s, want SUCCESS", tk.NodeName, tk.Status)
		}
		if tk.WorkerID == nil || *tk.WorkerID != "w1" {
			t.Fatalf("task %s worker = %v, want w1", tk.NodeName, tk.WorkerID)
		}
	}
	// 5. 日志：节点的 stdout 经 Worker 上报落库，可通过 Console 查询
	extractExec := inst1.Tasks[taskByNode["extract"]].ExecutionID
	code, raw, _ = httpCall(t, http.MethodGet, fmt.Sprintf("%s/api/executions/%s/logs", consoleURL, extractExec), nil)
	if code != http.StatusOK {
		t.Fatalf("get logs: HTTP %d %s", code, raw)
	}
	var logResp struct {
		Logs []struct {
			Content string `json:"content"`
		} `json:"logs"`
	}
	if err := json.Unmarshal(raw, &logResp); err != nil {
		t.Fatalf("decode logs: %v", err)
	}
	joined := ""
	for _, l := range logResp.Logs {
		joined += l.Content
	}
	if !strings.Contains(joined, "extract-ok") {
		t.Fatalf("extract logs = %q, want to contain extract-ok", joined)
	}

	// 6. 概览 / Worker 列表 / 静态页面
	code, raw, _ = httpCall(t, http.MethodGet, consoleURL+"/api/overview", nil)
	if code != http.StatusOK {
		t.Fatalf("overview: HTTP %d", code)
	}
	var overview struct {
		Leader struct {
			MasterID string `json:"master_id"`
		} `json:"leader"`
		Stats struct {
			JobsTotal      int `json:"jobs_total"`
			InstancesTotal int `json:"instances_total"`
			TasksSuccess   int `json:"tasks_success"`
			WorkersAlive   int `json:"workers_alive"`
		} `json:"stats"`
	}
	if err := json.Unmarshal(raw, &overview); err != nil {
		t.Fatalf("decode overview: %v", err)
	}
	if overview.Leader.MasterID != "m1-e2e" || overview.Stats.JobsTotal != 1 || overview.Stats.InstancesTotal != 1 ||
		overview.Stats.TasksSuccess < 4 || overview.Stats.WorkersAlive != 1 {
		t.Fatalf("unexpected overview: %s", raw)
	}
	code, raw, _ = httpCall(t, http.MethodGet, consoleURL+"/api/workers", nil)
	if code != http.StatusOK || !strings.Contains(string(raw), `"worker_id":"w1"`) || !strings.Contains(string(raw), `"host":"w1"`) {
		t.Fatalf("workers list: HTTP %d %s", code, raw)
	}
	code, raw, _ = httpCall(t, http.MethodGet, consoleURL+"/", nil)
	if code != http.StatusOK || !strings.Contains(string(raw), "MiniFlow") {
		t.Fatalf("index page: HTTP %d, len=%d", code, len(raw))
	}
	code, raw, _ = httpCall(t, http.MethodGet, consoleURL+"/app.js", nil)
	if code != http.StatusOK || !strings.Contains(string(raw), "layoutDag") {
		t.Fatalf("app.js: HTTP %d, len=%d", code, len(raw))
	}

	// 7. 有历史实例的任务禁止删除（409）；禁用后触发返回 409
	code, raw, _ = httpCall(t, http.MethodDelete, fmt.Sprintf("%s/api/jobs/%d", consoleURL, createdJob.ID), nil)
	if code != http.StatusConflict {
		t.Fatalf("delete job with instances: HTTP %d %s, want 409", code, raw)
	}
	disableBody := map[string]any{
		"name": "diamond-e2e", "cron_expr": "", "retry_limit": 0, "timeout_seconds": 20, "enabled": false,
		"dag_json": jobBody["dag_json"],
	}
	if code, raw, _ := httpCall(t, http.MethodPut, fmt.Sprintf("%s/api/jobs/%d", consoleURL, createdJob.ID), disableBody); code != http.StatusOK {
		t.Fatalf("disable job: HTTP %d %s", code, raw)
	}
	if code, raw, _ := httpCall(t, http.MethodPost, fmt.Sprintf("%s/api/jobs/%d/trigger", consoleURL, createdJob.ID), nil); code != http.StatusConflict {
		t.Fatalf("trigger disabled job: HTTP %d %s, want 409", code, raw)
	}
	enableBody := map[string]any{
		"name": "diamond-e2e", "cron_expr": "", "retry_limit": 0, "timeout_seconds": 20, "enabled": true,
		"dag_json": jobBody["dag_json"],
	}
	if code, raw, _ := httpCall(t, http.MethodPut, fmt.Sprintf("%s/api/jobs/%d", consoleURL, createdJob.ID), enableBody); code != http.StatusOK {
		t.Fatalf("re-enable job: HTTP %d %s", code, raw)
	}

	// 8. Standby Master 不接受触发：内部接口返回 503
	stCode, stRaw, _ := httpCall(t, http.MethodPost, "http://"+m2.httpAddr+"/internal/trigger", map[string]any{"job_id": createdJob.ID})
	if stCode != http.StatusServiceUnavailable {
		t.Fatalf("trigger on standby: HTTP %d %s, want 503", stCode, stRaw)
	}

	// 9. 模拟 Active Master 宕机：取消 m1 → m2 自动接管，Token 严格递增
	m1.stop()
	leader2 := waitMasterLeader(t, m2, true, 12*time.Second)
	if leader2.MasterID != "m2-e2e" || leader2.FencingToken <= token1 {
		t.Fatalf("failover leader info = %+v, want m2-e2e with token > %d", leader2, token1)
	}
	token2 := leader2.FencingToken

	// 10. 通过同一个 Console（其缓存的地址列表里 m1 已不可用）再次触发，应自动落到新 Leader m2
	code, raw, _ = httpCall(t, http.MethodPost, fmt.Sprintf("%s/api/jobs/%d/trigger", consoleURL, createdJob.ID), nil)
	if code != http.StatusOK {
		t.Fatalf("trigger after failover: HTTP %d %s, want 200", code, raw)
	}
	var trig2 struct {
		InstanceID int64 `json:"instance_id"`
	}
	if err := json.Unmarshal(raw, &trig2); err != nil || trig2.InstanceID == 0 {
		t.Fatalf("decode trigger2: %v %s", err, raw)
	}
	inst2 := waitInstanceSuccessViaConsole(t, consoleURL, trig2.InstanceID, 20*time.Second)
	if inst2.Instance.FencingToken != token2 {
		t.Fatalf("instance2 fencing_token = %d, want new leader token %d", inst2.Instance.FencingToken, token2)
	}
	for _, tk := range inst2.Tasks {
		if tk.Status != store.TaskSuccess {
			t.Fatalf("after failover task %s status = %s, want SUCCESS", tk.NodeName, tk.Status)
		}
	}
	// 旧实例仍是 SUCCESS，不受切主影响
	old, err := st.GetInstance(context.Background(), trig.InstanceID)
	if err != nil || old.Status != "SUCCESS" {
		t.Fatalf("old instance after failover = (%+v, %v), want SUCCESS", old, err)
	}
}

// TestE2E_WorkerFailureRetryOnAnotherWorker 覆盖：
// 任务在某 Worker 上运行中该 Worker 下线（进程退出/心跳停止）→ Detector 判定孤儿任务 → 重试预算内
// 重新调度到另一个存活 Worker → 成功（至少一次 + 状态机幂等）。
func TestE2E_WorkerFailureRetryOnAnotherWorker(t *testing.T) {
	st := newTestStore(t)
	c := newTestCache(t)

	m := startTestMaster(t, st, c, "m-drift", 1500*time.Millisecond)
	waitMasterLeader(t, m, true, 10*time.Second)

	w1 := startTestWorker(t, st, c, "w1", m.grpcAddr, 2, 150*time.Millisecond, 700*time.Millisecond)
	w2 := startTestWorker(t, st, c, "w2", m.grpcAddr, 2, 150*time.Millisecond, 700*time.Millisecond)
	waitWorkerAlive(t, st, "w1", 8*time.Second)
	waitWorkerAlive(t, st, "w2", 8*time.Second)
	workers := map[string]*workerHandle{"w1": w1, "w2": w2}

	marker := filepath.Join(t.TempDir(), "first-attempt.marker")
	script := fmt.Sprintf("if [ -f %s ]; then echo retry-ok; exit 0; else touch %s; echo first-attempt-started; sleep 30; fi", marker, marker)
	dagJSON := fmt.Sprintf(`{"nodes":[{"name":"flaky","command":"/bin/sh","args":["-c",%q]}],"edges":[]}`, script)
	job := createTestJob(t, st, "drift-job", 1, 20, nil, dagJSON)

	code, raw, _ := httpCall(t, http.MethodPost, "http://"+m.httpAddr+"/internal/trigger", map[string]any{"job_id": job.ID, "trigger_type": "MANUAL"})
	if code != http.StatusOK {
		t.Fatalf("trigger: HTTP %d %s", code, raw)
	}
	var trig struct {
		InstanceID int64 `json:"instance_id"`
	}
	if err := json.Unmarshal(raw, &trig); err != nil || trig.InstanceID == 0 {
		t.Fatalf("decode trigger: %v %s", err, raw)
	}
	tasks, err := st.ListTasksByInstance(context.Background(), trig.InstanceID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("ListTasksByInstance = (%d, %v), want 1 task", len(tasks), err)
	}
	execID := tasks[0].ExecutionID

	// 等待任务真正在某个 Worker 上进入 RUNNING
	var victim string
	deadline := time.Now().Add(10 * time.Second)
	for {
		tk, err := st.GetTaskByExecID(context.Background(), execID)
		if err == nil && tk.Status == store.TaskRunning && tk.WorkerID != nil {
			victim = *tk.WorkerID
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("task did not reach RUNNING in time (last=%+v, err=%v)", tk, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	survivor := "w2"
	if victim == "w2" {
		survivor = "w1"
	}
	// 被选中的 Worker 下线（优雅退出：取消运行中任务、标记 DEAD、删除 Redis 心跳）
	workers[victim].stop()

	// 任务应被重试并调度到另一个存活 Worker 上成功
	deadline = time.Now().Add(20 * time.Second)
	var final *store.TaskExecution
	for time.Now().Before(deadline) {
		tk, err := st.GetTaskByExecID(context.Background(), execID)
		if err == nil && tk.Status == store.TaskSuccess {
			final = tk
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if final == nil {
		tk, _ := st.GetTaskByExecID(context.Background(), execID)
		t.Fatalf("task did not succeed on survivor within 20s: %+v", tk)
	}
	if final.RetryCount != 1 {
		t.Fatalf("retry_count = %d, want 1", final.RetryCount)
	}
	if final.WorkerID == nil || *final.WorkerID != survivor {
		t.Fatalf("final worker = %v, want survivor %s", final.WorkerID, survivor)
	}
	// 日志在终态 CAS 之后异步落库，轮询等待写入完成
	joined := ""
	logDeadline := time.Now().Add(3 * time.Second)
	for {
		logs, err := st.ListTaskLogs(context.Background(), execID)
		if err != nil {
			t.Fatalf("ListTaskLogs: %v", err)
		}
		joined = ""
		for _, l := range logs {
			joined += l.Content
		}
		if strings.Contains(joined, "retry-ok") {
			break
		}
		if time.Now().After(logDeadline) {
			t.Fatalf("final logs = %q, want to contain retry-ok", joined)
		}
		time.Sleep(50 * time.Millisecond)
	}
	instRow, err := st.GetInstance(context.Background(), trig.InstanceID)
	if err != nil || instRow.Status != "SUCCESS" || instRow.FinishedAt == nil {
		t.Fatalf("instance = (%+v, %v), want SUCCESS", instRow, err)
	}
	// 下线的 Worker 最终应为 DEAD
	deadline = time.Now().Add(6 * time.Second)
	for {
		w, err := st.GetWorker(context.Background(), victim)
		if err == nil && w.Status == store.WorkerDead {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("victim worker %s not marked DEAD: %+v err=%v", victim, w, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	// 存活 Worker 保持 ALIVE
	alive, err := st.GetWorker(context.Background(), survivor)
	if err != nil || alive.Status != store.WorkerAlive {
		t.Fatalf("survivor worker = (%+v, %v), want ALIVE", alive, err)
	}
}
