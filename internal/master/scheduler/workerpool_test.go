package scheduler

import (
	"testing"

	"miniflow/internal/store"
)

func strPtr(s string) *string { return &s }

func TestPickLeastLoadedWorker(t *testing.T) {
	candidates := []workerCandidate{
		{WorkerID: "w1", Addr: "w1:9090", Active: 2, MaxConcurrency: 4}, // 0.50
		{WorkerID: "w2", Addr: "w2:9090", Active: 1, MaxConcurrency: 4}, // 0.25 ← 最低
		{WorkerID: "w3", Addr: "w3:9090", Active: 3, MaxConcurrency: 3}, // 1.00 满载，应被过滤
		{WorkerID: "w4", Addr: "", Active: 0, MaxConcurrency: 4},        // 无地址，应被过滤
		{WorkerID: "w5", Addr: "w5:9090", Active: 0, MaxConcurrency: 0}, // max=0，应被过滤
	}
	got, ok := pickLeastLoadedWorker(candidates)
	if !ok || got.WorkerID != "w2" {
		t.Fatalf("pickLeastLoadedWorker = (%+v, %v), want w2", got, ok)
	}
}

func TestPickLeastLoadedWorkerTieBreak(t *testing.T) {
	// 负载率相同（1/2 == 2/4）：Active 更小者优先
	cands := []workerCandidate{
		{WorkerID: "wB", Addr: "b:9090", Active: 2, MaxConcurrency: 4},
		{WorkerID: "wA", Addr: "a:9090", Active: 1, MaxConcurrency: 2},
	}
	got, ok := pickLeastLoadedWorker(cands)
	if !ok || got.WorkerID != "wA" {
		t.Fatalf("tie-break pick = (%+v, %v), want wA", got, ok)
	}

	// 负载率与 Active 都相同：按 WorkerID 字典序
	cands2 := []workerCandidate{
		{WorkerID: "w2", Addr: "2:9090", Active: 1, MaxConcurrency: 4},
		{WorkerID: "w1", Addr: "1:9090", Active: 1, MaxConcurrency: 4},
	}
	got, ok = pickLeastLoadedWorker(cands2)
	if !ok || got.WorkerID != "w1" {
		t.Fatalf("tie-break pick = (%+v, %v), want w1", got, ok)
	}
}

func TestPickLeastLoadedWorkerNoneAvailable(t *testing.T) {
	if _, ok := pickLeastLoadedWorker(nil); ok {
		t.Fatal("empty candidates should return false")
	}
	onlyFull := []workerCandidate{{WorkerID: "w1", Addr: "w1:9090", Active: 2, MaxConcurrency: 2}}
	if _, ok := pickLeastLoadedWorker(onlyFull); ok {
		t.Fatal("all-full candidates should return false")
	}
}

func TestWorkersToCandidatesAddsInflight(t *testing.T) {
	workers := []store.Worker{
		{WorkerID: "w1", Addr: strPtr("w1:9090"), ActiveTasks: 1, MaxConcurrency: 4},
		{WorkerID: "w2", Addr: nil, ActiveTasks: 3, MaxConcurrency: 4},
	}
	inflight := map[string]int{"w1": 3, "w2": 1}
	cands := workersToCandidates(workers, inflight)
	if len(cands) != 2 {
		t.Fatalf("len = %d, want 2", len(cands))
	}
	if cands[0].Active != 4 || cands[0].Addr != "w1:9090" {
		t.Fatalf("w1 candidate = %+v, want Active=4 Addr=w1:9090", cands[0])
	}
	if cands[1].Active != 4 || cands[1].Addr != "" {
		t.Fatalf("w2 candidate = %+v, want Active=4 Addr empty", cands[1])
	}
	// 预留 inflight 后 w1 达到上限，不应被选中（w2 也满载 → 无候选）
	if _, ok := pickLeastLoadedWorker(cands); ok {
		t.Fatal("expected no available worker once inflight is counted")
	}
}
