// Package store 封装 PostgreSQL 访问层：所有状态变更都通过 CAS + Fencing Token
// 校验，PostgreSQL 是 MiniFlow 唯一的状态真相源。
package store

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// 任务状态机（严格定义）：
//
//	PENDING ─下发─▶ DISPATCHED ─Worker接收─▶ RUNNING ─成功─▶ SUCCESS
//	                                            ├─失败─▶ FAILED
//	                                            └─超时─▶ TIMEOUT
//	FAILED / TIMEOUT ─(retry_count < retry_limit)─▶ PENDING（retry_count+1）
//	PENDING/DISPATCHED/RUNNING ─(实例已被判定失败)─▶ CANCELLED
const (
	TaskPending    = "PENDING"
	TaskDispatched = "DISPATCHED"
	TaskRunning    = "RUNNING"
	TaskSuccess    = "SUCCESS"
	TaskFailed     = "FAILED"
	TaskTimeout    = "TIMEOUT"
	TaskCancelled  = "CANCELLED"
)

// 实例状态。
const (
	InstanceRunning = "RUNNING"
	InstanceSuccess = "SUCCESS"
	InstanceFailed  = "FAILED"
)

// Worker 状态。
const (
	WorkerAlive = "ALIVE"
	WorkerDead  = "DEAD"
)

// TaskActiveStatuses 表示“已被 Master 下发/正在执行”的非终态集合。
var TaskActiveStatuses = []string{TaskDispatched, TaskRunning}

// TaskFailureStatuses 表示任务级失败的两个终态（可能被重试重置为 PENDING）。
var TaskFailureStatuses = []string{TaskFailed, TaskTimeout}

// JobDef 对应 job_def 表。
// DAGJSON 形如:
//
//	{"nodes":[{"name":"extract","command":"/bin/sh","args":["-c","echo hi"],"timeout_seconds":10}],
//	 "edges":[{"from":"extract","to":"load"}]}
type JobDef struct {
	ID             int64           `json:"id"`
	Name           string          `json:"name"`
	CronExpr       *string         `json:"cron_expr"`
	DAGJSON        json.RawMessage `json:"dag_json"`
	RetryLimit     int             `json:"retry_limit"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	Enabled        bool            `json:"enabled"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

// JobInstance 对应 job_instance 表。
type JobInstance struct {
	ID           int64      `json:"id"`
	JobID        int64      `json:"job_id"`
	JobName      string     `json:"job_name,omitempty"`
	TriggerType  string     `json:"trigger_type"`
	Status       string     `json:"status"`
	FencingToken int64      `json:"fencing_token"`
	StartedAt    *time.Time `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at"`
	CreatedAt    time.Time  `json:"created_at"`
}

// InstanceSummary 是实例列表页需要的聚合视图。
type InstanceSummary struct {
	JobInstance
	TaskTotal   int `json:"task_total"`
	TaskSuccess int `json:"task_success"`
	TaskFailed  int `json:"task_failed"`
	TaskActive  int `json:"task_active"`
	TaskPending int `json:"task_pending"`
}

// Edge 对应 dag_edge 表。
type Edge struct {
	FromNode string `json:"from"`
	ToNode   string `json:"to"`
}

// TaskExecution 对应 task_execution 表。
type TaskExecution struct {
	ID             int64      `json:"id"`
	InstanceID     int64      `json:"instance_id"`
	NodeName       string     `json:"node_name"`
	ExecutionID    uuid.UUID  `json:"execution_id"`
	WorkerID       *string    `json:"worker_id"`
	Status         string     `json:"status"`
	RetryCount     int        `json:"retry_count"`
	RetryLimit     int        `json:"retry_limit"`
	FencingToken   int64      `json:"fencing_token"`
	Version        int        `json:"version"`
	TimeoutSeconds int        `json:"timeout_seconds"`
	Command        string     `json:"command"`
	Args           []string   `json:"args"`
	DispatchedAt   *time.Time `json:"dispatched_at"`
	StartedAt      *time.Time `json:"started_at"`
	FinishedAt     *time.Time `json:"finished_at"`
	UpdatedAt      time.Time  `json:"updated_at"`

	// QueuedAt 是纯内存字段：任务进入调度队列的时刻，用于统计排队+下发延迟。
	QueuedAt time.Time `json:"-"`
}

// Worker 对应 worker_registry 表。
type Worker struct {
	WorkerID       string     `json:"worker_id"`
	Host           string     `json:"host"`
	Addr           *string    `json:"addr"`
	LastHeartbeat  *time.Time `json:"last_heartbeat"`
	ActiveTasks    int        `json:"active_tasks"`
	MaxConcurrency int        `json:"max_concurrency"`
	Status         string     `json:"status"`
	FencingToken   int64      `json:"fencing_token"`
	RegisteredAt   time.Time  `json:"registered_at"`
}

// WorkerHeartbeat 是 Worker 上报的最小负载信息。
type WorkerHeartbeat struct {
	WorkerID       string
	Host           string
	Addr           string
	ActiveTasks    int
	MaxConcurrency int
	Status         string
}

// TaskLog 对应 task_log 表。
type TaskLog struct {
	ID          int64     `json:"id"`
	ExecutionID uuid.UUID `json:"execution_id"`
	Content     string    `json:"content"`
	CreatedAt   time.Time `json:"created_at"`
}

// ---------------------------------------------------------------------------
// CAS / Fencing 结果
// ---------------------------------------------------------------------------

// Outcome 描述一次受保护写操作的结果。
type Outcome int

const (
	// OutcomeApplied: 写入生效（受影响行数 > 0）。
	OutcomeApplied Outcome = iota
	// OutcomeConflict: 状态不匹配（被其它并发操作抢先），放弃本次操作。
	OutcomeConflict
	// OutcomeFenced: Fencing Token 已过期（新 Master 已接管），调用方必须立即退出 Active。
	OutcomeFenced
)

// TransitionResult 是 CAS 写操作的统一返回值。
type TransitionResult struct {
	Outcome       Outcome
	CurrentStatus string // OutcomeConflict 时回填数据库中的当前状态（若存在）
	CurrentToken  int64
}

// Applied 返回本次写是否生效。
func (r TransitionResult) Applied() bool { return r.Outcome == OutcomeApplied }

// Fenced 返回是否被 Fencing Token 拒绝。
func (r TransitionResult) Fenced() bool { return r.Outcome == OutcomeFenced }

// NodeSpec 是创建实例时单个节点的快照。
type NodeSpec struct {
	Name           string
	Command        string
	Args           []string
	TimeoutSeconds int
	RetryLimit     int
	ExecutionID    uuid.UUID
}

// EdgeSpec 是创建实例时的一条 DAG 边。
type EdgeSpec struct {
	From string
	To   string
}

// CreateInstanceParams 是创建任务实例的入参（一次触发）。
type CreateInstanceParams struct {
	JobID       int64
	JobName     string
	TriggerType string
	Token       int64
	Nodes       []NodeSpec
	Edges       []EdgeSpec
}

// CreatedInstance 是触发成功后返回的实例信息。
type CreatedInstance struct {
	InstanceID int64
	Tasks      []*TaskExecution
}

// CancelledTask 记录被实例失败级联取消的任务。
type CancelledTask struct {
	ExecutionID uuid.UUID
	WorkerID    *string
	PrevStatus  string
}

// RecoveryStats 统计一次 Recovery/Reconcile 的处理条数。
type RecoveryStats struct {
	ReadyEnqueued   int
	RetriesRescued  int
	InstancesDone   int
	InstancesFailed int
}
