package scheduler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"miniflow/internal/store"
)

func TestQueueDedupAndPop(t *testing.T) {
	var depth atomic.Int32
	q := NewQueue(8, func(n int) { depth.Store(int32(n)) })
	task := &store.TaskExecution{ExecutionID: uuid.New(), NodeName: "a"}

	if !q.Push(context.Background(), task) {
		t.Fatal("first Push should succeed")
	}
	if q.Push(context.Background(), task) {
		t.Fatal("duplicate Push of same execution_id should be rejected")
	}
	if !q.Contains(task.ExecutionID) {
		t.Fatal("queue should contain task")
	}
	if q.Len() != 1 {
		t.Fatalf("Len = %d, want 1", q.Len())
	}
	if got := depth.Load(); got != 1 {
		t.Fatalf("depth callback = %d, want 1", got)
	}

	got, ok := q.Pop(context.Background())
	if !ok || got.ExecutionID != task.ExecutionID {
		t.Fatalf("Pop returned (%v, %v)", got, ok)
	}
	if q.Contains(task.ExecutionID) {
		t.Fatal("task should be removed from dedup set after Pop")
	}
	if q.Len() != 0 {
		t.Fatalf("Len = %d, want 0", q.Len())
	}

	// Pop 后同一个 ExecutionID 可以再次入队（重试场景）
	task2 := *task
	if !q.Push(context.Background(), &task2) {
		t.Fatal("re-Push after Pop should succeed")
	}
}

func TestQueuePopCanceledContext(t *testing.T) {
	q := NewQueue(2, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got, ok := q.Pop(ctx); ok || got != nil {
		t.Fatalf("Pop with canceled ctx = (%v, %v), want (nil, false)", got, ok)
	}
}

func TestQueuePushFullRespectsContext(t *testing.T) {
	q := NewQueue(1, nil)
	t1 := &store.TaskExecution{ExecutionID: uuid.New()}
	t2 := &store.TaskExecution{ExecutionID: uuid.New()}
	if !q.Push(context.Background(), t1) {
		t.Fatal("push t1 failed")
	}
	// 队列已满：Push 阻塞直到 ctx 超时，且不能留下脏的去重标记
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if q.Push(ctx, t2) {
		t.Fatal("Push should fail when queue is full and ctx expires")
	}
	if q.Contains(t2.ExecutionID) {
		t.Fatal("failed Push must not leave execution_id in dedup set")
	}
	// 腾出空间后可以成功
	if got, ok := q.Pop(context.Background()); !ok || got.ExecutionID != t1.ExecutionID {
		t.Fatal("pop t1 failed")
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if !q.Push(ctx2, t2) {
		t.Fatal("Push t2 should succeed after space is freed")
	}
}

func TestQueueNilTask(t *testing.T) {
	q := NewQueue(2, nil)
	if q.Push(context.Background(), nil) {
		t.Fatal("Push(nil) should return false")
	}
}
