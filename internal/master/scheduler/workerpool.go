package scheduler

import (
	"container/heap"

	"miniflow/internal/store"
)

// workerCandidate 是参与负载均衡选择的一个 Worker 快照。
type workerCandidate struct {
	WorkerID       string
	Addr           string
	Active         int // 心跳上报的 active_tasks + 本 Master 已预留/在途的任务数
	MaxConcurrency int
}

// workerHeap 是按负载率（Active/MaxConcurrency 越小越优先）排序的最小堆；
// 负载率相同时按 Active 升序，再按 WorkerID 字典序保证确定性。
type workerHeap []workerCandidate

func (h workerHeap) Len() int { return len(h) }
func (h workerHeap) Less(i, j int) bool {
	// 交叉相乘比较 Active_i/Max_i < Active_j/Max_j，避免浮点误差。
	lhs := int64(h[i].Active) * int64(h[j].MaxConcurrency)
	rhs := int64(h[j].Active) * int64(h[i].MaxConcurrency)
	if lhs != rhs {
		return lhs < rhs
	}
	if h[i].Active != h[j].Active {
		return h[i].Active < h[j].Active
	}
	return h[i].WorkerID < h[j].WorkerID
}
func (h workerHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *workerHeap) Push(x any)   { *h = append(*h, x.(workerCandidate)) }
func (h *workerHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// pickLeastLoadedWorker 使用最小堆从候选 Worker 中选出负载最低且未达到并发上限的一个。
//
// 候选来自 Redis 心跳缓存（或 PostgreSQL 兜底），Active 已包含本 Master 的预留任务，
// 过滤条件：Active < MaxConcurrency 且 Addr 非空。
func pickLeastLoadedWorker(candidates []workerCandidate) (workerCandidate, bool) {
	h := make(workerHeap, 0, len(candidates))
	for _, c := range candidates {
		if c.Addr == "" || c.MaxConcurrency <= 0 {
			continue
		}
		if c.Active >= c.MaxConcurrency {
			continue // 达到并发上限
		}
		h = append(h, c)
	}
	if len(h) == 0 {
		return workerCandidate{}, false
	}
	heap.Init(&h)
	return heap.Pop(&h).(workerCandidate), true
}

// heartbeatToCandidates 将 store.Worker 列表转换为候选（PG 兜底路径使用）。
func workersToCandidates(workers []store.Worker, inflight map[string]int) []workerCandidate {
	out := make([]workerCandidate, 0, len(workers))
	for _, w := range workers {
		addr := ""
		if w.Addr != nil {
			addr = *w.Addr
		}
		out = append(out, workerCandidate{
			WorkerID:       w.WorkerID,
			Addr:           addr,
			Active:         w.ActiveTasks + inflight[w.WorkerID],
			MaxConcurrency: w.MaxConcurrency,
		})
	}
	return out
}
