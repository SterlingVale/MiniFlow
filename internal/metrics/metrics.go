// Package metrics 定义 MiniFlow 的 Prometheus 指标。
//
// 指标清单（与方案 5.1 一一对应）：
//
//	Master:
//	  scheduler_tasks_triggered_total{job,trigger_type}   Counter
//	  scheduler_dag_parse_duration_seconds                Histogram
//	  scheduler_queue_depth                               Gauge
//	  scheduler_is_leader                                 Gauge (0/1)
//	  scheduler_fencing_token                             Gauge
//	  scheduler_db_write_rejected_total                   Counter  (Fencing 拒绝次数)
//	  task_retry_total                                    Counter
//	  scheduler_dispatch_latency_seconds                  Histogram (入队 -> 下发完成，含排队等待)
//	  scheduler_dispatch_step_seconds                     Histogram (单个下发处理步骤：选 Worker + CAS + gRPC，不含排队)
//	  scheduler_dispatch_total{result}                    Counter
//	  worker_heartbeat_age_seconds{worker_id}             Gauge
//	Worker:
//	  worker_active_tasks{worker_id}                      Gauge
//	  worker_task_execution_duration_seconds{status}      Histogram
//	  worker_heartbeat_age_seconds                        Gauge
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// MasterMetrics 是 Master 进程暴露的指标集合。每个 Master 实例持有独立 Registry，
// 便于测试中创建多个实例互不冲突。
type MasterMetrics struct {
	Registry *prometheus.Registry

	TasksTriggered     *prometheus.CounterVec
	DAGParseDuration   prometheus.Histogram
	QueueDepth         prometheus.Gauge
	IsLeader           prometheus.Gauge
	FencingToken       prometheus.Gauge
	DBWriteRejected    prometheus.Counter
	TaskRetryTotal     prometheus.Counter
	DispatchLatency    prometheus.Histogram
	DispatchStep       prometheus.Histogram
	DispatchTotal      *prometheus.CounterVec
	WorkerHeartbeatAge *prometheus.GaugeVec
	WorkersAlive       prometheus.Gauge
}

// NewMasterMetrics 创建并注册 Master 指标。
func NewMasterMetrics() *MasterMetrics {
	reg := prometheus.NewRegistry()
	m := &MasterMetrics{
		Registry: reg,
		TasksTriggered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "scheduler_tasks_triggered_total",
			Help: "Total number of job instances triggered, partitioned by job name and trigger type.",
		}, []string{"job", "trigger_type"}),
		DAGParseDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "scheduler_dag_parse_duration_seconds",
			Help:    "Latency of parsing and validating a DAG definition at trigger time.",
			Buckets: []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.05, 0.1},
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "scheduler_queue_depth",
			Help: "Number of tasks waiting in the in-memory scheduling queue.",
		}),
		IsLeader: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "scheduler_is_leader",
			Help: "1 if this master currently holds the advisory lock and is active, 0 otherwise.",
		}),
		FencingToken: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "scheduler_fencing_token",
			Help: "Current fencing token held by this master (0 when standby).",
		}),
		DBWriteRejected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "scheduler_db_write_rejected_total",
			Help: "Number of DB writes rejected because the fencing token was stale.",
		}),
		TaskRetryTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "task_retry_total",
			Help: "Total number of task retries scheduled.",
		}),
		DispatchLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "scheduler_dispatch_latency_seconds",
			Help:    "Latency from a task entering the scheduling queue to a successful dispatch (DB CAS + worker RPC accepted).",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}),
		DispatchStep: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "scheduler_dispatch_step_seconds",
			Help:    "Latency of one dispatch handling step (pick worker + DB CAS + worker RPC accepted), excluding queue wait.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}),
		DispatchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "scheduler_dispatch_total",
			Help: "Total dispatch attempts by result.",
		}, []string{"result"}),
		WorkerHeartbeatAge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "worker_heartbeat_age_seconds",
			Help: "Age in seconds since the last heartbeat observed by the active master.",
		}, []string{"worker_id"}),
		WorkersAlive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "scheduler_workers_alive",
			Help: "Number of workers considered alive by the active master.",
		}),
	}
	reg.MustRegister(
		m.TasksTriggered, m.DAGParseDuration, m.QueueDepth, m.IsLeader, m.FencingToken,
		m.DBWriteRejected, m.TaskRetryTotal, m.DispatchLatency, m.DispatchStep, m.DispatchTotal,
		m.WorkerHeartbeatAge, m.WorkersAlive,
	)
	return m
}

// Handler 返回 Prometheus 抓取 handler。
func (m *MasterMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// WorkerMetrics 是 Worker 进程暴露的指标集合。
type WorkerMetrics struct {
	Registry *prometheus.Registry

	ActiveTasks           *prometheus.GaugeVec
	TaskExecutionDuration *prometheus.HistogramVec
	HeartbeatAge          prometheus.Gauge
}

// NewWorkerMetrics 创建并注册 Worker 指标。
func NewWorkerMetrics() *WorkerMetrics {
	reg := prometheus.NewRegistry()
	m := &WorkerMetrics{
		Registry: reg,
		ActiveTasks: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "worker_active_tasks",
			Help: "Number of tasks currently executing on the worker.",
		}, []string{"worker_id"}),
		TaskExecutionDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "worker_task_execution_duration_seconds",
			Help:    "Task execution duration observed by the worker, partitioned by final status.",
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300},
		}, []string{"status"}),
		HeartbeatAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "worker_heartbeat_age_seconds",
			Help: "Seconds since the worker last successfully published a heartbeat (0 right after success).",
		}),
	}
	reg.MustRegister(m.ActiveTasks, m.TaskExecutionDuration, m.HeartbeatAge)
	return m
}

// Handler 返回 Prometheus 抓取 handler。
func (m *WorkerMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
