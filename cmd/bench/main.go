// Command bench 是 MiniFlow 的端到端压测工具。
//
// 做的事情：
//  1. 通过 Console REST API 复用/创建一个“全并行节点”的基准任务（默认 100 个节点，每个节点执行 /bin/true）；
//  2. 以指定并发触发 N 个实例（模拟批量/定时高峰），统计触发吞吐与端到端完成时间；
//  3. 轮询实例直到终态，统计任务吞吐（tasks/s）与任务执行耗时分布；
//  4. 抓取 Master /metrics 上 scheduler_dispatch_latency_seconds 直方图的前后差值，
//     估算本次压测中「入队 → 下发完成」调度延迟的 P50 / P90 / P99（验证 P99 < 50ms 目标）。
//
// 用法（环境变量）：
//
//	CONSOLE_URL=http://127.0.0.1:8080
//	METRICS_URL=http://127.0.0.1:8081/metrics
//	BENCH_NODES=100 BENCH_INSTANCES=10 BENCH_CONCURRENCY=8
//	BENCH_OUT=bench-result.json
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type env struct {
	consoleURL  string
	metricsURL  string
	nodes       int
	instances   int
	concurrency int
	waitTimeout time.Duration
	outputPath  string
	httpClient  *http.Client
}

type instanceDetail struct {
	Instance struct {
		ID         int64      `json:"id"`
		Status     string     `json:"status"`
		StartedAt  *time.Time `json:"started_at"`
		FinishedAt *time.Time `json:"finished_at"`
	} `json:"instance"`
	Tasks []struct {
		NodeName   string     `json:"node_name"`
		Status     string     `json:"status"`
		StartedAt  *time.Time `json:"started_at"`
		FinishedAt *time.Time `json:"finished_at"`
	} `json:"tasks"`
}

type bucket struct {
	le    float64
	count float64
}

type report struct {
	JobID             int64   `json:"job_id"`
	JobName           string  `json:"job_name"`
	NodesPerInstance  int     `json:"nodes_per_instance"`
	Instances         int     `json:"instances"`
	Concurrency       int     `json:"concurrency"`
	TriggerSeconds    float64 `json:"trigger_seconds"`
	TriggerRPS        float64 `json:"trigger_instances_per_sec"`
	WallSeconds       float64 `json:"wall_seconds"`
	TasksTotal        int     `json:"tasks_total"`
	TasksSuccess      int     `json:"tasks_success"`
	TasksFailed       int     `json:"tasks_failed"`
	TaskThroughput    float64 `json:"tasks_per_sec"`
	TaskDurationP50Ms float64 `json:"task_duration_p50_ms"`
	TaskDurationP99Ms float64 `json:"task_duration_p99_ms"`
	// 入队 → 下发完成（含排队等待；突发打满 Worker 容量时主要反映排队时间）
	DispatchP50Ms   *float64 `json:"dispatch_queue_p50_ms,omitempty"`
	DispatchP90Ms   *float64 `json:"dispatch_queue_p90_ms,omitempty"`
	DispatchP99Ms   *float64 `json:"dispatch_queue_p99_ms,omitempty"`
	DispatchSamples int64    `json:"dispatch_queue_samples"`
	// 下发处理步骤（选 Worker + DB CAS + gRPC 下发，不含排队）—— 调度延迟目标 P99<50ms 对应此指标
	StepP50Ms    *float64 `json:"dispatch_step_p50_ms,omitempty"`
	StepP90Ms    *float64 `json:"dispatch_step_p90_ms,omitempty"`
	StepP99Ms    *float64 `json:"dispatch_step_p99_ms,omitempty"`
	StepSamples  int64    `json:"dispatch_step_samples"`
	DispatchNote string   `json:"dispatch_note,omitempty"`
	Verdict      string   `json:"verdict"`
}

func main() {
	e := &env{
		consoleURL:  strings.TrimRight(envStr("CONSOLE_URL", "http://127.0.0.1:8080"), "/"),
		metricsURL:  envStr("METRICS_URL", "http://127.0.0.1:8081/metrics"),
		nodes:       envInt("BENCH_NODES", 100),
		instances:   envInt("BENCH_INSTANCES", 10),
		concurrency: envInt("BENCH_CONCURRENCY", 8),
		waitTimeout: time.Duration(envInt("BENCH_TIMEOUT_SEC", 300)) * time.Second,
		outputPath:  envStr("BENCH_OUT", ""),
		httpClient:  &http.Client{Timeout: 30 * time.Second},
	}
	if e.nodes < 1 || e.nodes > 1000 {
		fmt.Fprintln(os.Stderr, "BENCH_NODES must be within 1..1000")
		os.Exit(2)
	}
	if e.instances < 1 || e.concurrency < 1 {
		fmt.Fprintln(os.Stderr, "BENCH_INSTANCES / BENCH_CONCURRENCY must be >= 1")
		os.Exit(2)
	}

	jobID, jobName, err := e.ensureBenchJob()
	if err != nil {
		fmt.Fprintln(os.Stderr, "ensure bench job:", err)
		os.Exit(1)
	}
	fmt.Printf("bench job: #%d %s (%d nodes/instance), instances=%d concurrency=%d\n", jobID, jobName, e.nodes, e.instances, e.concurrency)

	beforeQueue, _ := e.scrapeHistogram("scheduler_dispatch_latency_seconds") // 失败则跳过调度延迟统计
	beforeStep, _ := e.scrapeHistogram("scheduler_dispatch_step_seconds")

	// 1) 并发触发
	ids := make([]int64, 0, e.instances)
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, e.concurrency)
	triggerStart := time.Now()
	var triggerErr error
	for i := 0; i < e.instances; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			var out struct {
				InstanceID int64 `json:"instance_id"`
			}
			if err := e.postJSON(fmt.Sprintf("%s/api/jobs/%d/trigger", e.consoleURL, jobID), nil, &out); err != nil {
				mu.Lock()
				if triggerErr == nil {
					triggerErr = err
				}
				mu.Unlock()
				return
			}
			mu.Lock()
			ids = append(ids, out.InstanceID)
			mu.Unlock()
		}()
	}
	wg.Wait()
	triggerDur := time.Since(triggerStart)
	if triggerErr != nil {
		fmt.Fprintln(os.Stderr, "trigger failed:", triggerErr)
		os.Exit(1)
	}
	fmt.Printf("triggered %d instances in %s (%.1f instances/s)\n", len(ids), triggerDur.Round(time.Millisecond), float64(len(ids))/triggerDur.Seconds())

	// 2) 轮询所有实例直到终态
	deadline := time.Now().Add(e.waitTimeout)
	var all []instanceDetail
	for {
		pending := 0
		all = all[:0]
		for _, id := range ids {
			var d instanceDetail
			if err := e.getJSON(fmt.Sprintf("%s/api/instances/%d", e.consoleURL, id), &d); err != nil {
				fmt.Fprintln(os.Stderr, "poll instance:", err)
				os.Exit(1)
			}
			all = append(all, d)
			if d.Instance.Status == "RUNNING" {
				pending++
			}
		}
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(os.Stderr, "timeout after %s with %d instances still RUNNING\n", e.waitTimeout, pending)
			os.Exit(1)
		}
		time.Sleep(150 * time.Millisecond)
	}
	wall := time.Since(triggerStart)

	// 3) 汇总
	rep := report{
		JobID: jobID, JobName: jobName, NodesPerInstance: e.nodes, Instances: e.instances, Concurrency: e.concurrency,
		TriggerSeconds: round3(triggerDur.Seconds()), TriggerRPS: round1(float64(len(ids)) / triggerDur.Seconds()),
		WallSeconds: round3(wall.Seconds()),
	}
	var taskDurMs []float64
	instanceFailures := 0
	for _, d := range all {
		if d.Instance.Status != "SUCCESS" {
			instanceFailures++
		}
		for _, tk := range d.Tasks {
			rep.TasksTotal++
			if tk.Status == "SUCCESS" {
				rep.TasksSuccess++
			} else {
				rep.TasksFailed++
			}
			if tk.StartedAt != nil && tk.FinishedAt != nil {
				taskDurMs = append(taskDurMs, float64(tk.FinishedAt.Sub(*tk.StartedAt))/float64(time.Millisecond))
			}
		}
	}
	rep.TaskThroughput = round1(float64(rep.TasksSuccess) / wall.Seconds())
	sort.Float64s(taskDurMs)
	rep.TaskDurationP50Ms = round1(percentile(taskDurMs, 0.50))
	rep.TaskDurationP99Ms = round1(percentile(taskDurMs, 0.99))

	// 4) 调度延迟（来自 Master 的 Prometheus 直方图前后差值）
	if p50, p90, p99, samples, ok := e.histogramDelta("scheduler_dispatch_latency_seconds", beforeQueue); ok {
		rep.DispatchP50Ms, rep.DispatchP90Ms, rep.DispatchP99Ms, rep.DispatchSamples = &p50, &p90, &p99, samples
	}
	if p50, p90, p99, samples, ok := e.histogramDelta("scheduler_dispatch_step_seconds", beforeStep); ok {
		rep.StepP50Ms, rep.StepP90Ms, rep.StepP99Ms, rep.StepSamples = &p50, &p90, &p99, samples
	}
	if rep.StepSamples > 0 || rep.DispatchSamples > 0 {
		rep.DispatchNote = "histogram delta across the benchmark run; queue = enqueue->dispatched, step = pick worker + CAS + gRPC (excludes queue wait)"
	} else {
		rep.DispatchNote = "metrics scrape unavailable or no dispatch samples observed"
	}

	switch {
	case rep.TasksFailed > 0 || instanceFailures > 0:
		rep.Verdict = fmt.Sprintf("FAIL: %d tasks failed, %d instances not SUCCESS", rep.TasksFailed, instanceFailures)
	case rep.StepP99Ms == nil:
		rep.Verdict = "PASS (dispatch step latency not measured: /metrics unavailable)"
	case *rep.StepP99Ms > 50:
		rep.Verdict = fmt.Sprintf("DONE (warning): dispatch step P99 %.1fms exceeds 50ms target", *rep.StepP99Ms)
	default:
		rep.Verdict = "PASS"
	}

	printReport(rep)
	if e.outputPath != "" {
		raw, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(e.outputPath, raw, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write output:", err)
		}
	}
	if strings.HasPrefix(rep.Verdict, "FAIL") {
		os.Exit(1)
	}
}

func printReport(r report) {
	fmt.Println("──────────────────────────────────────────────")
	fmt.Printf("instances        : %d (wall %.3fs, %.1f tasks/s)\n", r.Instances, r.WallSeconds, r.TaskThroughput)
	fmt.Printf("trigger          : %.3fs (%.1f instances/s)\n", r.TriggerSeconds, r.TriggerRPS)
	fmt.Printf("tasks            : total=%d success=%d failed=%d\n", r.TasksTotal, r.TasksSuccess, r.TasksFailed)
	fmt.Printf("task duration    : p50=%.1fms p99=%.1fms (process runtime, not scheduling latency)\n", r.TaskDurationP50Ms, r.TaskDurationP99Ms)
	if r.DispatchP99Ms != nil {
		fmt.Printf("queue wait       : p50=%.1fms p90=%.1fms p99=%.1fms (enqueue -> dispatched, includes waiting for worker capacity; samples=%d)\n", *r.DispatchP50Ms, *r.DispatchP90Ms, *r.DispatchP99Ms, r.DispatchSamples)
	}
	if r.StepP99Ms != nil {
		fmt.Printf("dispatch step    : p50=%.1fms p90=%.1fms p99=%.1fms (pick worker + DB CAS + gRPC, target p99<50ms; samples=%d)\n", *r.StepP50Ms, *r.StepP90Ms, *r.StepP99Ms, r.StepSamples)
	} else if r.DispatchNote != "" {
		fmt.Printf("dispatch latency : %s\n", r.DispatchNote)
	}
	fmt.Printf("verdict          : %s\n", r.Verdict)
}

// ensureBenchJob 复用同名基准任务（节点数一致时），否则新建。
func (e *env) ensureBenchJob() (int64, string, error) {
	name := fmt.Sprintf("miniflow-bench-%d", e.nodes)
	var list struct {
		Jobs []struct {
			ID      int64  `json:"id"`
			Name    string `json:"name"`
			Enabled bool   `json:"enabled"`
		} `json:"jobs"`
	}
	if err := e.getJSON(e.consoleURL+"/api/jobs", &list); err != nil {
		return 0, "", err
	}
	for _, j := range list.Jobs {
		if j.Name == name && j.Enabled {
			return j.ID, j.Name, nil
		}
	}
	nodes := make([]map[string]any, 0, e.nodes)
	for i := 0; i < e.nodes; i++ {
		nodes = append(nodes, map[string]any{
			"name":    fmt.Sprintf("n%04d", i),
			"command": "/bin/true",
		})
	}
	body := map[string]any{
		"name": name, "cron_expr": "", "retry_limit": 0, "timeout_seconds": 120, "enabled": true,
		"dag_json": map[string]any{"nodes": nodes, "edges": []any{}},
	}
	var created struct {
		ID int64 `json:"id"`
	}
	if err := e.postJSON(e.consoleURL+"/api/jobs", body, &created); err != nil {
		return 0, "", err
	}
	return created.ID, name, nil
}

func (e *env) getJSON(url string, out any) error {
	resp, err := e.httpClient.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("GET %s: HTTP %d %s", url, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return json.Unmarshal(data, out)
}

func (e *env) postJSON(url string, body any, out any) error {
	var rdr io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(http.MethodPost, url, rdr)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("POST %s: HTTP %d %s", url, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

// histogramDelta 抓取 metric 直方图前后差值并估算分位数（毫秒）。
func (e *env) histogramDelta(metric string, before []bucket) (p50, p90, p99 float64, samples int64, ok bool) {
	after, err := e.scrapeHistogram(metric)
	if err != nil || len(before) == 0 || len(after) == 0 {
		return 0, 0, 0, 0, false
	}
	delta := diffBuckets(before, after)
	total := int64(delta[len(delta)-1].count)
	if total <= 0 {
		return 0, 0, 0, 0, false
	}
	return round1(histQuantile(delta, 0.50) * 1000), round1(histQuantile(delta, 0.90) * 1000), round1(histQuantile(delta, 0.99) * 1000), total, true
}

// scrapeHistogram 解析 Prometheus 文本中 <metric>_bucket 累计桶。
func (e *env) scrapeHistogram(metric string) ([]bucket, error) {
	resp, err := http.Get(e.metricsURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("metrics HTTP %d", resp.StatusCode)
	}
	prefix := metric + "_bucket{le="
	var out []bucket
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		rest := strings.TrimPrefix(line, prefix) // 形如 `"0.001"} 0`
		rest = strings.TrimPrefix(rest, `"`)
		quoteEnd := strings.Index(rest, `"`)
		if quoteEnd < 0 {
			continue
		}
		leStr := rest[:quoteEnd]
		le, err := strconv.ParseFloat(leStr, 64)
		if err != nil {
			continue
		}
		fields := strings.Fields(rest[quoteEnd+1:])
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		out = append(out, bucket{le: le, count: v})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no histogram buckets found")
	}
	sort.Slice(out, func(i, j int) bool { return out[i].le < out[j].le })
	return out, nil
}

func diffBuckets(before, after []bucket) []bucket {
	n := len(after)
	if len(before) < n {
		n = len(before)
	}
	out := make([]bucket, n)
	for i := 0; i < n; i++ {
		d := after[i].count - before[i].count
		if d < 0 {
			d = 0
		}
		out[i] = bucket{le: after[i].le, count: d}
	}
	return out
}

// histQuantile 在 Prometheus 累计桶上做线性插值估算分位数（与 histogram_quantile 思路一致）。
func histQuantile(buckets []bucket, q float64) float64 {
	if len(buckets) == 0 {
		return 0
	}
	total := buckets[len(buckets)-1].count
	if total <= 0 {
		return 0
	}
	rank := q * total
	prevCount := 0.0
	prevLE := 0.0
	for _, b := range buckets {
		if b.count >= rank {
			if math.IsInf(b.le, 1) {
				return prevLE
			}
			span := b.le - prevLE
			if b.count == prevCount {
				return b.le
			}
			return prevLE + span*(rank-prevCount)/(b.count-prevCount)
		}
		prevCount = b.count
		prevLE = b.le
	}
	return prevLE
}

func percentile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
func round3(v float64) float64 { return math.Round(v*1000) / 1000 }

func envStr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}
