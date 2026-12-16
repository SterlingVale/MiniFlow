package scheduler

import (
	"context"
	"sync"

	"github.com/google/uuid"

	"miniflow/internal/store"
)

// Queue 是内存调度队列（chan + 去重集合）。
//
// 定位：纯加速结构，DB 才是真相源。
//   - 容量有限（默认 20000），满时 Push 阻塞形成背压；
//   - 同一个 execution_id 在队列中最多存在一份（去重），重复 Enqueue 是幂等的；
//   - Master 重启/切主时整个队列被丢弃，由 Recovery Manager 从 DB 重建。
type Queue struct {
	ch      chan *store.TaskExecution
	mu      sync.Mutex
	inQueue map[uuid.UUID]struct{}
	onDepth func(int)
}

// NewQueue 创建队列；onDepth 在深度变化时被回调（用于更新 Prometheus Gauge）。
func NewQueue(capacity int, onDepth func(int)) *Queue {
	if capacity <= 0 {
		capacity = 20000
	}
	return &Queue{
		ch:      make(chan *store.TaskExecution, capacity),
		inQueue: make(map[uuid.UUID]struct{}, 1024),
		onDepth: onDepth,
	}
}

// Push 尝试把任务放入队列；已存在或 ctx 结束时返回 false。
func (q *Queue) Push(ctx context.Context, task *store.TaskExecution) bool {
	if task == nil {
		return false
	}
	q.mu.Lock()
	if _, ok := q.inQueue[task.ExecutionID]; ok {
		q.mu.Unlock()
		return false
	}
	q.inQueue[task.ExecutionID] = struct{}{}
	q.mu.Unlock()

	select {
	case q.ch <- task:
		if task.QueuedAt.IsZero() {
			task.QueuedAt = nowUTC()
		}
		q.reportDepth()
		return true
	case <-ctx.Done():
		q.mu.Lock()
		delete(q.inQueue, task.ExecutionID)
		q.mu.Unlock()
		return false
	}
}

// Pop 阻塞取出一个任务；ctx 结束时返回 false。
func (q *Queue) Pop(ctx context.Context) (*store.TaskExecution, bool) {
	select {
	case <-ctx.Done():
		return nil, false
	case task := <-q.ch:
		q.mu.Lock()
		delete(q.inQueue, task.ExecutionID)
		q.mu.Unlock()
		q.reportDepth()
		return task, true
	}
}

// Len 返回当前队列深度。
func (q *Queue) Len() int { return len(q.ch) }

// Contains 判断任务是否仍在队列中（测试用）。
func (q *Queue) Contains(id uuid.UUID) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	_, ok := q.inQueue[id]
	return ok
}

func (q *Queue) reportDepth() {
	if q.onDepth != nil {
		q.onDepth(len(q.ch))
	}
}
