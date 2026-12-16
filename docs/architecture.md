# MiniFlow 架构设计

本文档描述 MiniFlow 的整体架构、数据模型、核心流程与一致性/高可用设计。实现与文档如有出入，以 `internal/` 下源码为准。

## 1. 总览

MiniFlow 由四类进程组成：

| 进程 | 入口 | 职责 |
| --- | --- | --- |
| **Master** | `cmd/master` | 选主（Active/Standby）、触发任务、调度下发、结算上报、故障检测、恢复对账、Cron 调度、暴露 HTTP/gRPC |
| **Worker** | `cmd/worker` | 向 Master 上报心跳与负载，接收 `Dispatch/Cancel`，在独立进程组中执行任务并上报状态与日志 |
| **Console** | `cmd/console` | Web 控制台静态资源 + REST API；读路径直连 PG，触发请求转发给 Active Master |
| **Bench**（工具） | `cmd/bench` | 端到端压测：触发、轮询、统计吞吐与调度延迟 |

外部依赖：

- **PostgreSQL**：唯一状态真相源（任务定义、实例、DAG 边、节点执行记录、日志、Worker 注册表、Fencing 守卫行）。
- **Redis**：仅承载易失/加速数据——Worker 心跳缓存与负载视图、Leader 广播、ExecutionID 幂等加速键。与 PostgreSQL 的交互全部以 PG 为准。

```
                    ┌──────────────┐
   Browser ────────▶│ Console :8080│──────┐ (GET 读 PG)
                    └──────────────┘      │ (POST trigger → Active Master /internal/trigger)
                            │             ▼
                            │      ┌──────────────┐        ┌──────────────┐
                            └─────▶│  Master(s)   │◀──────▶│  PostgreSQL  │
                                   │ Active/Stby  │        │  (真相源)     │
                                   └──────┬───────┘        └──────────────┘
                                          │ gRPC Dispatch/Cancel      ▲
                                          ▼                           │ 心跳/注册
                                   ┌──────────────┐   gRPC Report ────┘
                                   │   Workers    │──────────────▶ Master
                                   └──────┬───────┘
                                          │ heartbeat (Redis EX 30s)
                                          ▼
                                   ┌──────────────┐
                                   │    Redis     │◀── Leader 广播、负载缓存（可丢失）
                                   └──────────────┘
```

## 2. 目录与包职责

```
cmd/master, cmd/worker, cmd/console, cmd/bench

internal/
├── master/
│   ├── election/    Elector：PG advisory lock 选主、Fencing Token 申请、租约 keepalive、Revoke
│   ├── dag/         解析/校验 DAG（未知字段拒绝、节点名正则、边去重、Kahn 环检测、确定性拓扑序）
│   ├── scheduler/   Queue（chan+去重+容量背压+深度指标）、workerHeap 负载均衡、Scheduler
│   ├── detector/    Failure Detector：Worker 心跳超时、孤儿任务漂移、任务级超时
│   ├── recovery/    Recovery Manager：启动恢复 + 周期对账
│   ├── master.go    Runtime：生命周期、任期上下文、Cron 热加载、Leader 广播、协调各组件
│   └── http.go      Master HTTP 管理接口
├── worker/
│   ├── runner/      子进程执行器：Setpgid 进程组、超时/取消 SIGKILL、日志缓冲、本地去重与补发
│   ├── heartbeat/   Looper：Redis+PG 双写心跳、CPU/内存采集、Notify 立即心跳
│   ├── reporter/    向 Master 上报 RUNNING / 终态（带重试与 leader hint）
│   └── worker.go    Runtime：gRPC WorkerService、幂等门、优雅退出
├── store/           PG 访问层：CAS + Fencing 守卫、实例/任务/Worker/Job、迁移
├── cache/           Redis 封装：心跳、Leader、幂等键（全部按"可失败降级"设计）
├── rpc/             gRPC 服务端公共拦截器、Worker 客户端连接池、Worker→Master Reporter
├── metrics/         Prometheus 指标（MasterMetrics / WorkerMetrics，独立 Registry）
├── console/         Console REST API 与静态资源
├── config/          环境变量读取
└── logging/         slog JSON 日志
```

## 3. 数据模型（PostgreSQL）

迁移在 `migrations/0001_init.sql`，通过 `//go:embed *.sql` 内嵌进二进制；Master 启动时在事务级 advisory lock 保护下幂等执行（`RUN_MIGRATIONS=true`）。在原始方案 7 张表基础上做了**只增不改**的必要补充：

| 表 | 作用 | 关键约束/索引 | 相对方案的追加 |
| --- | --- | --- | --- |
| `job_def` | 任务定义（DAG JSON、Cron、重试、超时、启用） | PK `id` | — |
| `job_instance` | 一次触发 = 一个实例 | `idx_instance_status`、`idx_instance_job` | — |
| `dag_edge` | 实例的 DAG 依赖（持久化，用于重算入度） | `UNIQUE(instance_id, from_node, to_node)` | — |
| `task_execution` | 节点执行记录（核心表） | `UNIQUE(execution_id)`、`UNIQUE(instance_id, node_name)`、`idx_task_status`、`idx_task_worker`、`idx_task_active`（部分索引） | `retry_limit`（触发时从 job_def 快照，重试判定无需 JOIN）、`command/args`（节点命令快照，运行中改任务定义不影响已有实例）、`dispatched_at`（DISPATCHED 超时判定）；状态新增 `CANCELLED` |
| `worker_registry` | Worker 注册表（心跳 PG 兜底） | PK `worker_id` | `addr`（gRPC 地址）、`fencing_token`、`registered_at` |
| `task_log` | Worker 上报的任务日志 | `idx_task_log_exec(execution_id, id)` | — |
| `leader_epoch` | **Fencing 守卫行**（单行 `id=1`） | `CHECK (id = 1)` | 新增表：记录当前已当选的最大 Token，所有写路径额外要求 `leader_epoch.fencing_token <= $token` |
| `fencing_token_seq` | Fencing Token 来源 | SEQUENCE | 单调递增、永不回退 |

**为什么需要 `leader_epoch` 表**（重要）：仅靠行级 `WHERE fencing_token <= $token` 只能挡住"新 Master 已经写过的行"。旧 Leader 被网络分区后，若它去写一行新 Leader 从未碰过的 `PENDING` 任务（该行 `fencing_token = 0`），行级条件无法拒绝。新 Master 当选后第一件事就是把 `leader_epoch.fencing_token` 推进到自己的 Token；此后任何旧 Token 的写（无论目标行是什么）都会因 `EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id=1 AND e.fencing_token <= $token)` 为假而影响 0 行 → 被判定 `OutcomeFenced`。

## 4. 状态机

### 4.1 任务（task_execution.status）

```
                 dispatch 成功
   ┌─────────┐ ───────────────▶ ┌────────────┐  Worker 上报 RUNNING  ┌─────────┐
   │ PENDING │                  │ DISPATCHED │ ─────────────────────▶│ RUNNING │
   └─────────┘ ◀─────────────── └────────────┘                       └─────────┘
        ▲       下发失败回滚          │                                    │
        │       (retry_count+1)      │ 任务级超时（DISPATCHED 起算）        │ 失败/超时/成功
        │                            ▼                                    ▼
        │                       ┌─────────┐   retry_count < retry_limit 时重试
        └───────────────────────│ FAILED / TIMEOUT / SUCCESS            │
                                └─────────┘
   实例被判定失败时：PENDING / DISPATCHED / RUNNING ──▶ CANCELLED
```

- **所有迁移都是 SQL CAS**：`UPDATE ... WHERE execution_id = $1 AND status = ANY($expected) AND fencing_token <= $token AND EXISTS(epoch 守卫)`；影响行数为 0 时由 `classifyTask` 判定原因：`epoch > token` 或行 `fencing_token > token` → `OutcomeFenced`；否则 `OutcomeConflict` 并返回当前状态，调用方按幂等语义处理。
- 重试预算在 SQL 内原子判定：`RetryResetToPending` 的 `WHERE` 包含 `retry_count < retry_limit`，并发/重复调用只会有一次生效，不需要先读后写。

### 4.2 实例（job_instance.status）

- 触发时 `RUNNING`（同事务插入 `dag_edge` + `task_execution` 快照 + `fencing_token`）。
- 全部任务 `SUCCESS` → `FinalizeInstanceSuccess`（SQL 原子检查"存在任务且不存在非 SUCCESS 任务"）。
- 出现重试耗尽的 `FAILED/TIMEOUT` 任务 → `FinalizeInstanceFailed` + `CancelTasksForInstance`（`FOR UPDATE` 锁住活跃任务，批量 CAS 为 `CANCELLED`，返回被取消列表用于向 Worker 发 `Cancel` RPC）。

### 4.3 Worker（worker_registry.status）

`ALIVE ⇄ DEAD`：Worker 心跳写 `ALIVE`（同时刷新 `last_heartbeat`、`active_tasks`、`max_concurrency`、`addr`）；Detector 在超过 `WORKER_TIMEOUT` 未更新时以 Fencing 保护的 CAS 标 `DEAD`（`WHERE status='ALIVE' AND last_heartbeat < $staleBefore AND fencing_token <= $token AND epoch 守卫`）；Worker 优雅退出时主动 `MarkWorkerOffline` 并删除 Redis 心跳。

## 5. 关键流程

### 5.1 选主与 Fencing（`internal/master/election`）

1. Elector 使用**独立的单连接 pgxpool**（`MaxConns=1`，连接不因空闲被回收），保证 `pg_try_advisory_lock(lockID)` 与会话绑定；锁 ID 默认 `0x4D696E69`（"Mini"）。独立连接也避免业务连接池的复用/重置导致锁意外释放。
2. 抢锁成功后在**同一条持锁连接**上：`SELECT nextval('fencing_token_seq')` → `UPDATE leader_epoch SET fencing_token=$1, holder=$2, updated_at=NOW() WHERE id=1`，两步成功才算当选。
3. 持锁期间每 2s 在锁连接上 `SELECT 1` 做保活；连接断开或查询失败 → 本地立即撤销租约（连接断开时 PG 自动释放会话级 advisory lock，Standby 1s 内重试接管）。
4. 主动退位（收到 `Revoke`，如写路径观察到 Fenced 或进程收到 SIGTERM）时：取消任期上下文（停止调度、Detector、Recovery、Cron、广播）→ 在锁连接上 `pg_advisory_unlock` → `Hijack` 取走底层连接并关闭，确保锁彻底释放。
5. `Runtime` 每次选主成功都会创建全新的 Scheduler、Detector、Recovery 实例与任期上下文；旧任期 goroutine 全部退出，内存队列被丢弃（由 Recovery 从 PG 重建）。

### 5.2 触发任务（Scheduler.TriggerJob）

1. 校验 `token != 0`（否则 `ErrNotLeader`）；读取 `job_def`，禁用则 `ErrJobDisabled`。
2. `dag.Parse`（含未知字段拒绝、环检测），记录 `scheduler_dag_parse_duration_seconds`。
3. 按拓扑序构造节点快照（节点级 `timeout_seconds` 覆盖任务默认值，`retry_limit` 快照，每个节点生成 UUID `execution_id`）。
4. `CreateInstance`：**一个事务**内插入 `job_instance`、`dag_edge`（`unnest` 批量）、`task_execution`（`unnest` 批量），三条语句都带 `leader_epoch` 守卫；任一守卫失败（行数不符/无返回）→ `ErrFenced` → 触发 Fenced 退位流程。
5. 入度为 0 的节点立即 `queue.Push`（队列去重 + 容量背压），`scheduler_tasks_triggered_total{job,trigger_type}` +1。

Cron 触发：Active Master 内用 `robfig/cron/v3`（标准 5 段）加载 `enabled=true AND cron_expr IS NOT NULL` 的任务，每 `CRON_RELOAD_INTERVAL`（默认 15s）热加载；触发 goroutine 调用同一个 `TriggerJob(ctx, jobID, "CRON")`。

### 5.3 调度下发（Scheduler）

每个 Dispatch Worker 协程循环：`queue.Pop → dispatchOne`：

1. **选 Worker + 预留**：`reserveWorker` 读取候选（优先 Redis 心跳，超 `WorkerTimeout` 的过滤；Redis 不可用/为空回退 `store.ListWorkers`），加上本 Master 的 `inflightCounts` 后交给最小堆 `pickLeastLoadedWorker`：过滤 `Addr != "" && MaxConcurrency > 0 && Active < MaxConcurrency`，按负载率 `Active/MaxConcurrency` 升序（交叉相乘避免浮点误差），并列按 `Active` 再按 `WorkerID` 字典序。选中后在锁内写入 `inflight[execID]` 并 `inflightCounts[workerID]++`，防止并发下发超卖。
2. **没有可用 Worker**：任务仍在 DB 为 `PENDING`。协程等待"容量释放"事件 `wakeCh`（任务终态/取消释放 inflight 时唤醒）或短退避 `NoWorkerBackoff`（默认 25ms）超时，然后重新 `Push`。这样避免固定长 sleep 把吞吐封顶。
3. **CAS**：`MarkDispatched(execID, workerID, token)`（`PENDING → DISPATCHED`，带 fencing 守卫）。失败时区分：`Fenced` → 退位；`Conflict`（已被其它流程改动/取消）→ 放弃并清 inflight。
4. **gRPC Dispatch**（超时 `DISPATCH_TIMEOUT` 默认 3s）：先写 DB 再 RPC，保证中间宕机不丢任务。
   - `accepted` → `scheduler_dispatch_total{result="dispatched"}` +1，观测 `scheduler_dispatch_latency_seconds`（入队→下发完成，含排队）与 `scheduler_dispatch_step_seconds`（本步骤净耗时）。
   - `duplicate` → 保持 `DISPATCHED`，Worker 会异步补发最终结果（见 5.5）。
   - RPC 失败 / `at_capacity` 拒绝 → 清 inflight，`RetryResetToPending(from=[DISPATCHED])` 回滚（`retry_count+1`，失败时 `task_retry_total` +1），按 `RETRY_BACKOFF` 重新入队；若预算已耗尽（Conflict 且状态仍为 DISPATCHED）→ `MarkTerminal FAILED` → 实例失败流程。

内存队列 `Queue`：`chan`（容量 `QUEUE_CAPACITY` 默认 20000，满时 Push 阻塞形成背压）+ `inQueue` 去重集合（同一 ExecutionID 最多一份）+ 深度回调更新 `scheduler_queue_depth`。`task.QueuedAt` 记录入队时刻用于延迟统计。

### 5.4 任务完成上报与子节点推进（Scheduler.HandleReport）

Worker 通过 gRPC `MasterService.ReportTask` 上报；Master gRPC 服务收到请求时若自己不是 Leader 返回 `FailedPrecondition("not leader")`，Worker 的 Reporter 收到后会从 Redis 获取新 Leader hint 并切换目标（候选顺序：上次成功/提示的 Leader → Redis 广播的 Leader → 静态 `MASTER_ADDRS` 列表轮询）。上报处理使用任期上下文（+10s 超时），保证退位后不会继续写。

- **RUNNING 上报**：`MarkRunning`（`DISPATCHED → RUNNING`）。`Applied` → `accepted`；`Conflict` 时按当前状态：已 `RUNNING` → 幂等接受；被重置为 `PENDING` → `Accepted=false, Retryable=false`（Worker 端中止本地子进程）；已终态 → `terminal=true`（Worker 停止）；Fenced → `retryable=true`。
- **SUCCESS 上报**：`MarkTerminal(from=[DISPATCHED, RUNNING], SUCCESS)`。
  - `Applied`：清 inflight → 追加日志（`task_log`）→ `onTaskSuccess`：`ListReadyChildren(instanceID, node)`（子节点所有父任务都 SUCCESS 才就绪，入度由 SQL `NOT EXISTS` 即时推导）→ 逐个入队；若实例全部任务成功 → `FinalizeInstanceSuccess`。
  - 已是 `SUCCESS` → 幂等接受（重复上报不覆盖）；被重置为 `PENDING` → 拒绝并让 Worker 停止；其它终态 → `terminal`。
- **FAILED / TIMEOUT 上报**：`MarkTerminal(from=[DISPATCHED, RUNNING], status)`。`Applied`（或同一失败终态的重复上报）→ 清 inflight → 追加日志 → `handleTaskFailureAfterTerminal`：尝试 `RetryResetToPending(from=[status])`；成功则重新入队（`task_retry_total` +1）；否则若 `CurrentStatus == status` 说明重试预算耗尽 → `onTerminalFailure` → `FailInstance`（实例 CAS FAILED + 取消剩余任务 + 对 DISPATCHED/RUNNING 被取消任务异步发 `Cancel` RPC）。
- 重复的 FAILED 上报（同一终态）会幂等重跑"重试重置/终态失败"流程：若上次在重试流转前崩溃，这次能补上；若已经重置为 PENDING，`RetryResetToPending(from=[FAILED])` 影响 0 行且预算未变，不会重复消耗预算（因为状态已是 PENDING 不属于 `from`）——整体幂等。

### 5.5 Worker 侧执行与幂等（`internal/worker`）

**gRPC `WorkerService.Dispatch` 处理流程**：

1. 参数校验（`execution_id`、`command` 必填）；`runner.Submit` 返回 `Accepted/Duplicate/at_capacity`。
2. **幂等门 `idempotencyGate`**（仅当 `runner.IsKnown(execID)` 为 false 时执行）：
   - Redis `SETNX miniflow:idem:{execID}`（TTL 24h）成功 → 允许执行；
   - 键已存在 → 查 PG `GetTaskByExecID`：`SUCCESS` → 直接异步补发成功上报（不重复执行）；`RUNNING/DISPATCHED` → 判定重复下发并拒绝（`accepted=false, duplicate=true`），由原执行者上报结果；其它状态 → 删除键重新 `SETNX` 抢占；
   - Redis 故障 → 直接放行（正确性由 PG 状态机 CAS 与唯一索引兜底）。
3. Runner 内部再次去重：同一 ExecutionID 正在执行 → `Duplicate`；近期（`FinishedTTL` 10 分钟）已完成 → `Duplicate` 并异步重发一次 `OnFinish` 结果补报。

**Runner（`internal/worker/runner`）**：

- 并发由带缓冲 channel `sem` 控制（`MAX_CONCURRENCY`），已满返回 `at_capacity`（Master 回滚重试）。
- `exec.Command(command, args...)` + `SysProcAttr{Setpgid: true}` 创建独立进程组；工作目录 `WORK_DIR` 在启动时确保存在。
- 超时：`time.Timer(timeout_seconds)` 到期 → `syscall.Kill(-pgid, SIGKILL)` 杀**整个进程组**（包括 sh 派生的孙子进程）→ 结果 `TIMEOUT`；Master `Cancel` 请求 → 同样杀进程组 → `FAILED("canceled by master: ...")`。Go 协程无法从外部强制终止，必须用进程隔离兜底。
- stdout/stderr 合并写入有界缓冲（保留最后 `MAX_LOG_BYTES`，默认 64KB），随结果上报落库。
- `OnStart` 回调在进程启动前触发：刷新心跳 + 异步上报 `RUNNING`；若 Master 明确拒绝（`!Accepted`，如任务已被重置为 PENDING/已终态）则 `abort` 杀掉本地任务。

**Worker 运行时（`worker.go`）**：

- gRPC 监听 `GRPC_LISTEN`（默认 :9090），可选 metrics/healthz 监听 `METRICS_LISTEN`（默认 :9091）。
- 心跳循环 `heartbeat.Looper`：启动立即 beat，此后每 `HEARTBEAT_INTERVAL`（默认 10s）或在任务开始/结束时 `Notify` 立即 beat；同时写 Redis（`EX HEARTBEAT_TTL`，默认 30s）与 PG `worker_registry`，并采集 `/proc/loadavg` 与 `/proc/meminfo` 计算 CPU%/内存%。
- 优雅退出（SIGTERM/SIGINT）：`GracefulStop` 停止接收新任务 → `runner.Shutdown` 取消运行中任务（杀进程组，OnFinish 上报 FAILED）→ 等待上报 goroutine（≤3s）→ 取消心跳 → `MarkWorkerOffline` + 删除 Redis 心跳键（Master 下一轮扫描立即漂移任务）→ 关闭 metrics 服务与上报器。

### 5.6 Failure Detector（`internal/master/detector`，默认每 5s）

严格分离两条通道：

1. **节点心跳**（只判 Worker 进程存活）：合并 PG `worker_registry.last_heartbeat` 与 Redis 心跳 `timestamp` 取较新者，超过 `WORKER_TIMEOUT`（默认 30s）未更新 → `MarkWorkerDead`（CAS + Fencing），更新 `worker_heartbeat_age_seconds{worker_id}` 与 `scheduler_workers_alive`。
2. **孤儿任务漂移**：`ListOrphanActiveTasks`（DISPATCHED/RUNNING 但 Worker 不在 ALIVE 注册表或不存在）→ 对每个任务调用 `FailActiveTask(task, FAILED, "worker ... is dead")`：CAS `MarkTerminal(from=[DISPATCHED, RUNNING], FAILED)` → 清 inflight → 记日志 → 走重试/终态失败流程（与 Worker 上报共用同一套处理）。
3. **任务级超时**：`ListTimedOutTasks`（`COALESCE(started_at, dispatched_at, updated_at) + timeout_seconds < NOW()`，只看任务自身超时，与心跳无关）→ `FailActiveTask(task, TIMEOUT, ...)`；若任务处于 `RUNNING`（有 worker_id）则异步发 `Cancel` RPC 让 Worker 杀掉进程组（`DISPATCHED` 超时的任务 Worker 可能还没开始执行或正在上报，Cancel 由 Worker 的 CAS 兜底）。

`FailActiveTask` 中若 CAS 返回 `Fenced` 则调用 `onFenced` → 向 Elector 请求退位。

### 5.7 Recovery Manager（`internal/master/recovery`）

每次当选后立即执行一轮 `Run`（失败重试），此后每 `RECONCILE_INTERVAL`（默认 10s）周期对账：

1. `ListRetryableTerminalTasks`（FAILED/TIMEOUT 且 `retry_count < retry_limit`）→ `RetryResetToPending` → 重新入队（修复"已记录失败但重试流转中断"的任务）；
2. `ListReadyPending`（RUNNING 实例中 PENDING 且不存在未 SUCCESS 的父节点——通过 `dag_edge` + `task_execution` 相关子查询即时推导入度）→ 入队（重建内存队列）；
3. `FinalizeAllSuccessInstances`（所有任务 SUCCESS 但实例仍 RUNNING）→ 收尾 SUCCESS；
4. `ListRunningWithTerminalFailure`（RUNNING 实例中存在重试耗尽的 FAILED/TIMEOUT 任务）→ `FailInstance`（级联取消）。

说明：`DISPATCHED/RUNNING` 状态的任务不在 Recovery 中重置，统一交给 Failure Detector 按各自 `timeout_seconds` 兜底——避免"重建队列"与"任务仍在 Worker 上执行"产生并发重复；即便重复也由幂等语义兜底。

### 5.8 Console 与触发路由（`internal/console`）

- 静态资源：`web/embed.go` 用 `//go:embed static/*` 内嵌，`GET /` 提供 SPA。
- 读 API 直接查询 PG（`store.GetOverview/ListJobs/ListInstances/GetInstance/ListEdges/ListTasksByInstance/ListTaskLogs/ListWorkers`）。
- 写 API：
  - `POST/PUT /api/jobs`：服务端用 `dag.Parse` 校验 DAG（含环检测）与 `cron.ParseStandard` 校验 Cron，规范化后落库；
  - `DELETE /api/jobs/{id}`：有历史实例返回 409（`ErrJobHasInstances`，由 `NOT EXISTS (SELECT 1 FROM job_instance ...)` 保护）；
  - `POST /api/jobs/{id}/trigger`：把触发请求转发给 Active Master 的 `POST /internal/trigger`。候选地址顺序：Redis 广播的 Leader → 配置的 `MASTER_HTTP_ADDRS` 列表 → Standby 返回的 `X-Leader-Addr` 提示；遇到连接失败或 503 自动尝试下一个/重试一轮，4xx 业务错误（任务不存在/被禁用/DAG 非法）直接透传。
- 手动触发只允许通过 Active Master 执行（Standby 的 `/internal/trigger` 返回 503 + `X-Leader-Addr`），因为创建实例是受 Fencing 保护的 Master 写路径。

### 5.9 Cron 调度

Active Master 的 `cronLoop`：加载所有启用且 `cron_expr` 非空的任务并注册 `robfig/cron/v3`（标准 5 段，本地时区）；每 `CRON_RELOAD_INTERVAL` 检查任务定义变化（新增/修改/禁用/删除）并热重建；触发时调用 `TriggerJob(ctx, jobID, "CRON")`，失败（如 Fenced）记录日志并依赖下一轮重试或对账兜底。仅 Active Master 运行 cronLoop，天然避免重复触发；主备切换后新 Leader 15s 内重新加载。

## 6. 一致性语义

- **投递语义：at-least-once**。网络超时/进程崩溃都可能让同一 ExecutionID 被下发多次。
- **效果幂等（不宣称 exactly-once）**：
  - ExecutionID 全局唯一 + PG 唯一索引；
  - Master 下发 `PENDING→DISPATCHED` CAS 保证一个任务同一时刻只有一个"有效"下发；
  - Worker 本地去重（运行中/已完成 TTL）+ 结果补发（重复下发时补报结果，而不是重复执行）；
  - 所有上报结算与实例状态变更都是 CAS，重复终态上报幂等；
  - 任务副作用（如写外部系统）需要业务侧自行按 `execution_id` 做幂等——文档与面试问答中已明确。
- **Fencing 不变式**：任意时刻数据库只接受 `token >= leader_epoch.fencing_token` 的写；`leader_epoch` 只在当选事务中随 Token 单调推进；因此旧 Leader 的任何写都不会生效，且会被主动识别（`OutcomeFenced`）后立即退位。
- **队列可重建**：内存队列是纯加速结构；Master 重启/切主后由 Recovery 从 PG 重建就绪任务。

## 7. 可观测性

Master（`GET :8081/metrics`）：

| 指标 | 类型 | 说明 |
| --- | --- | --- |
| `scheduler_tasks_triggered_total{job,trigger_type}` | Counter | 触发实例数 |
| `scheduler_dag_parse_duration_seconds` | Histogram | 触发时 DAG 解析校验耗时 |
| `scheduler_queue_depth` | Gauge | 内存队列深度 |
| `scheduler_is_leader` | Gauge | 1=Active，0=Standby |
| `scheduler_fencing_token` | Gauge | 当前持有的 Fencing Token |
| `scheduler_db_write_rejected_total` | Counter | 被 Fencing 拒绝的写次数 |
| `task_retry_total` | Counter | 任务重试次数 |
| `scheduler_dispatch_latency_seconds` | Histogram | 入队 → 下发完成（含排队等待） |
| `scheduler_dispatch_step_seconds` | Histogram | 单次下发处理步骤（选 Worker + CAS + gRPC，不含排队） |
| `scheduler_dispatch_total{result}` | Counter | 下发结果：`dispatched / no_worker / conflict / duplicate / rpc_failed` |
| `worker_heartbeat_age_seconds{worker_id}` | Gauge | Detector 观测到的心跳年龄 |
| `scheduler_workers_alive` | Gauge | 存活 Worker 数 |

Worker（`GET :9091/metrics`）：

| 指标 | 类型 | 说明 |
| --- | --- | --- |
| `worker_active_tasks{worker_id}` | Gauge | 当前执行中任务数 |
| `worker_task_execution_duration_seconds{status}` | Histogram | 任务执行耗时（按终态） |
| `worker_heartbeat_age_seconds` | Gauge | 距上次心跳成功的时间 |

Grafana 预置大盘 `deploy/grafana/dashboards/miniflow.json` 包含 7 个面板：调度吞吐、调度延迟（step/queue P50/P99）、队列与 DAG 解析、HA Leader 时间线、Active Master 数量、在线 Worker/活跃任务、Worker 健康（心跳年龄 + 执行耗时 P99）。

日志：所有进程输出 slog JSON 到 stdout（字段含 `service`、`instance`，并按模块加 `module`、`execution_id` 等），可直接被 `docker logs` / Loki / ELK 采集。

## 8. 已知取舍与后续可以做的事

- 默认单 Master 单点写（Active-Standby 而非多写分片）；1000 tasks/s 的调度能力取决于 PG 写延迟与单 Master CPU，扩展方向：批量 CAS / 分片调度 / 多 Master 按 job 分片。
- 调度队列与 `inflight` 预留是进程内内存结构，切主后依赖 Recovery 与 Detector 收敛（有秒级窗口）。
- Worker 侧任务执行没有 cgroups/容器级资源隔离，仅进程组 + 超时强杀；如需更强隔离可把命令执行替换为容器运行时。
- Redis 仅做加速，所有使用点均已实现"降级到 PG"的路径；Redis 长时间不可用时心跳的 PG 写入仍维持失败检测工作，但 `idempotencyGate` 的 SETNX 短路与 Leader 广播失效会退化为静态地址轮询。