# MiniFlow API 文档

MiniFlow 对外提供三套接口：

1. **Console REST API**（默认 `:8080`）——前端与外部用户使用；
2. **Master 管理 HTTP**（默认 `:8081`）——指标、健康检查、Leader 查询、内部触发；
3. **gRPC 接口**（Master/Worker 默认 `:9090`）——Master ↔ Worker 之间的数据面。

所有 HTTP JSON 接口出错时返回 `{"error": "<消息>"}`，并带对应 HTTP 状态码（400 参数错误、404 不存在、409 状态冲突、503 无可用 Leader、504 转发超时）。

---

## 1. Console REST API

Base URL：`http://<console-host>:8080`

静态页面：`GET /`（内嵌的 Web 控制台 SPA）。

### 1.1 健康检查

`GET /api/healthz` → `200 {"status":"ok"}`

### 1.2 概览

`GET /api/overview`

```json
{
  "stats": {
    "jobs_total": 3, "jobs_enabled": 2,
    "instances_total": 10, "instances_running": 1,
    "workers_alive": 3, "workers_total": 3,
    "tasks_pending": 2, "tasks_running": 1,
    "tasks_success": 40, "tasks_failed": 1
  },
  "leader": {
    "master_id": "master1",
    "grpc_addr": "master1:9090",
    "http_addr": "master1:8081",
    "fencing_token": 7,
    "updated_at": "2026-12-16T10:00:00+08:00"
  }
}
```

`leader` 来自 Redis 广播（Master 当选/续期时写入）；Redis 不可用或尚无 Leader 时为 `null`。

### 1.3 任务定义

#### 数据结构

```json
{
  "id": 1,
  "name": "etl-demo",
  "cron_expr": "*/5 * * * *",          // 可为 null（仅手动触发）
  "dag_json": {
    "nodes": [
      { "name": "extract",   "command": "/bin/sh", "args": ["-c", "echo extract-ok"], "timeout_seconds": 10 },
      { "name": "transform", "command": "/bin/sh", "args": ["-c", "echo transform-ok"] },
      { "name": "load",      "command": "/bin/sh", "args": ["-c", "echo load-ok"] }
    ],
    "edges": [
      { "from": "extract",   "to": "transform" },
      { "from": "transform", "to": "load" }
    ]
  },
  "retry_limit": 2,
  "timeout_seconds": 300,
  "enabled": true,
  "created_at": "2026-12-16T09:00:00+08:00",
  "updated_at": "2026-12-16T09:00:00+08:00"
}
```

**DAG JSON 约束**（`internal/master/dag`）：

- `nodes` 非空；`name` 匹配 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$` 且同一 DAG 内唯一；
- 每个节点 `command` 非空；`args` 可选；`timeout_seconds` 可选（`0` 表示继承任务的 `timeout_seconds`）；
- `edges` 可空（全并行）；`from/to` 必须指向已存在节点，不允许自环、重复边；使用 **Kahn 算法**检测环，成环返回 `invalid dag: cycle detected: ...`；
- 未知 JSON 字段会被拒绝（防止拼写错误被静默忽略）。

#### 接口列表

| 方法与路径 | 说明 | 成功响应 |
| --- | --- | --- |
| `GET /api/jobs` | 列出所有任务定义 | `200 {"jobs": [Job...]}` |
| `POST /api/jobs` | 创建任务定义 | `201 Job` |
| `PUT /api/jobs/{id}` | 更新任务定义（全量字段；`enabled` 不传保持原值；`timeout_seconds` 为 0 时默认 300） | `200 Job` |
| `DELETE /api/jobs/{id}` | 删除任务定义；**已有历史实例时返回 409**（请改用禁用） | `200 {"deleted": 1}` |
| `POST /api/jobs/{id}/trigger` | 手动触发一次，Console 转发给 Active Master | `200 {"instance_id": 12, "job_id": 1}` |

创建/更新请求体（`POST /api/jobs`、`PUT /api/jobs/{id}`）：

```json
{
  "name": "etl-demo",
  "cron_expr": "*/5 * * * *",
  "dag_json": { "nodes": [...], "edges": [...] },
  "retry_limit": 2,
  "timeout_seconds": 300,
  "enabled": true
}
```

校验规则：`name` 非空且 ≤128 字符；`cron_expr` 为 5 段标准表达式（`robfig/cron/v3` 的 `ParseStandard`，空字符串表示清空）；`retry_limit` 0~100；`timeout_seconds` 1~604800（默认 300）。保存时会规范化 `dag_json`（去除多余空白/未知字段）。

触发错误码：

| 状态码 | 含义 |
| --- | --- |
| 200 | 触发成功，实例已创建并入队 |
| 400 | 任务 id 非法 |
| 404 | 任务不存在 |
| 409 | 任务已禁用（`{"error":"job is disabled"}`） |
| 503 | 当前没有可用 Leader（Console 已尝试所有候选 Master 与 `X-Leader-Addr` 提示后仍失败） |
| 504 | 转发触发请求超时（15s） |

示例：

```bash
curl -s -X POST http://127.0.0.1:8080/api/jobs -H 'Content-Type: application/json' -d '{
  "name":"smoke",
  "cron_expr":"",
  "retry_limit":1,
  "timeout_seconds":60,
  "dag_json":{
    "nodes":[
      {"name":"extract","command":"/bin/sh","args":["-c","echo extract-ok"]},
      {"name":"transform","command":"/bin/sh","args":["-c","echo transform-ok"]}
    ],
    "edges":[{"from":"extract","to":"transform"}]
  }
}'
curl -s -X POST http://127.0.0.1:8080/api/jobs/1/trigger
# {"instance_id":1,"job_id":1}
```

### 1.4 实例

| 方法与路径 | 说明 | 成功响应 |
| --- | --- | --- |
| `GET /api/instances` | 最近实例列表（含任务计数聚合，按 id 倒序） | `200 {"instances":[InstanceSummary...]}` |
| `GET /api/instances/{id}` | 实例详情：实例 + DAG 边 + 全部任务 | `200 {"instance":InstanceSummary,"edges":[...],"tasks":[...]}` |

`InstanceSummary` 字段：`id, job_id, job_name, trigger_type("MANUAL"/"CRON"), status("RUNNING"/"SUCCESS"/"FAILED"), fencing_token, started_at, finished_at, created_at, task_total, task_success, task_failed, task_active, task_pending`。

`TaskExecution` 字段：`id, instance_id, node_name, execution_id, worker_id, status, retry_count, retry_limit, fencing_token, version, timeout_seconds, command, args, dispatched_at, started_at, finished_at, updated_at`。任务状态取值：`PENDING / DISPATCHED / RUNNING / SUCCESS / FAILED / TIMEOUT / CANCELLED`。

`edges` 元素：`{"from":"extract","to":"transform"}`。

### 1.5 任务日志

`GET /api/executions/{execution_id}/logs`

```json
{
  "execution_id": "0b0e...",
  "task": { "...TaskExecution..." },
  "logs": [
    { "id": 1, "execution_id": "0b0e...", "content": "extract-ok\n", "created_at": "2026-12-16T10:00:01+08:00" }
  ]
}
```

日志由 Worker 随终态上报一起写入 `task_log`（stdout+stderr 合并，仅保留尾部 `MAX_LOG_BYTES`，默认 64KB）。

### 1.6 Worker 列表

`GET /api/workers` → `200 {"workers":[...]}`

每个 Worker：`worker_id, host, addr, last_heartbeat, active_tasks, max_concurrency, status("ALIVE"/"DEAD"), fencing_token, registered_at, heartbeat_age_seconds`。

---

## 2. Master 管理 HTTP（默认 `:8081`）

| 方法与路径 | 说明 |
| --- | --- |
| `GET /healthz` | 存活探针，恒 `200 {"status":"ok","master_id":"master1"}` |
| `GET /readyz` | 就绪探针：Active 返回 `200 {"status":"active","master_id","fencing_token"}`；Standby 返回 `503 {"status":"standby","master_id"}` |
| `GET /metrics` | Prometheus 指标（见 architecture.md §7） |
| `GET /internal/leader` | `{"is_leader":true,"master_id","fencing_token","grpc_addr","http_addr"}`；若自己不是 Leader 且 Redis 有广播，会附带已知 Leader 的 `grpc_addr/http_addr` |
| `POST /internal/trigger` | 内部触发。仅 Active 接受；非 Leader 返回 `503 {"error":"not leader"}`，若已知 Active 的 HTTP 地址则同时设置响应头 `X-Leader-Addr: host:port`。请求体 `{"job_id":1,"trigger_type":"MANUAL"}`；成功 `200 {"instance_id":1,"job_id":1}`；任务不存在 404；禁用 409；缺少 `job_id` 400 |

```bash
curl -s http://127.0.0.1:18081/internal/leader
curl -s -X POST http://127.0.0.1:18081/internal/trigger -H 'Content-Type: application/json' -d '{"job_id":1}'
```

---

## 3. gRPC 接口

协议定义：`api/proto/miniflow/v1/miniflow.proto`；生成代码：`internal/rpc/pb/`。

### 3.1 `miniflow.v1.WorkerService`（Worker 实现，Master 调用）

```protobuf
service WorkerService {
  rpc Dispatch(DispatchRequest) returns (DispatchResponse);
  rpc Cancel(CancelRequest) returns (CancelResponse);
}

message DispatchRequest {
  string execution_id = 1;       // UUID，全局幂等键
  int64 instance_id = 2;
  string node_name = 3;
  string command = 4;
  repeated string args = 5;
  int32 timeout_seconds = 6;
  int32 retry_count = 7;         // 第几次尝试（从 0 开始）
}

message DispatchResponse {
  bool accepted = 1;             // true: 已接受并异步执行
  bool duplicate = 2;            // true: 该 execution_id 已在本 Worker 执行/已完成（已尝试补报结果）
  string reason = 3;             // accepted / duplicate / at_capacity / invalid / ...
}

message CancelRequest { string execution_id = 1; string reason = 2; }
message CancelResponse { bool found = 1; }
```

`Dispatch` 语义：

- `accepted=true, duplicate=false`：已接受执行（Master 保持 `DISPATCHED`，等待后续 `ReportTask`）；
- `accepted=false, duplicate=true`：重复下发（同一 ExecutionID 正在执行或刚完成，已完成时 Worker 会补发终态结果）；Master **不**回滚；
- `accepted=false, duplicate=false`（`reason=at_capacity` 等）：未接受；Master 将任务 `DISPATCHED→PENDING` 回滚重试；
- `Cancel`：尽力终止该 ExecutionID 的本地子进程组；`found` 表示本地是否存在该任务。

### 3.2 `miniflow.v1.MasterService`（所有 Master 实现，Worker/Console 调用）

```protobuf
service MasterService {
  rpc ReportTask(ReportTaskRequest) returns (ReportTaskResponse);
  rpc GetLeader(GetLeaderRequest) returns (GetLeaderResponse);
}

message ReportTaskRequest {
  string execution_id = 1;
  string worker_id = 2;
  string status = 3;             // RUNNING / SUCCESS / FAILED / TIMEOUT
  string message = 4;            // 失败原因 / 退出码等
  string logs = 5;               // stdout+stderr 尾部（有界）
  int32 exit_code = 6;
  int64 started_at_unix_ms = 7;
  int64 finished_at_unix_ms = 8;
}

message ReportTaskResponse {
  bool accepted = 1;             // CAS 生效，或幂等的重复上报被接受
  bool terminal = 2;             // 服务端任务已处于终态/已取消，Worker 可停止重试
  bool retryable = 3;            // 服务端暂无法处理（非 Leader/内部错误），Worker 应换 Master 重试
  string reason = 4;
}

message GetLeaderRequest {}
message GetLeaderResponse {
  bool is_leader = 1;
  string master_id = 2;
  int64 fencing_token = 3;
  string leader_grpc_addr = 4;
  string leader_http_addr = 5;
}
```

`ReportTask` 返回语义：

| 场景 | accepted | terminal | retryable | Worker 行为 |
| --- | --- | --- | --- | --- |
| 状态迁移生效（RUNNING / 终态） | true | 否 | 否 | 结束本次上报 |
| 幂等重复上报（已是同一终态等） | true | 视情况 | 否 | 结束本次上报 |
| 任务已被重置为 PENDING（重试中，由新一轮下发执行） | false | 否 | false | 中止本地任务、停止重试 |
| 已被实例失败取消 / 已是其它终态 | false | true | 否 | 停止重试 |
| 自己不是 Leader | false | 否 | true | 从 Redis/GetLeader 找新 Leader 重试 |
| Fenced（Token 过期） | false | 否 | true | 同上（Master 侧同时触发退位） |
| 其它内部错误 | false | 否 | true | 退避重试 |

Worker 侧 Reporter 的候选 Master 顺序：最近成功/Leader 提示的地址 → Redis 广播的 Leader `grpc_addr` → 静态 `MASTER_ADDRS` 列表，指数退避重试直到收到 `accepted=true`、`terminal=true` 或 `retryable=false`。

`GetLeader` 供 Worker/工具查询当前 Master 状态。

---

## 4. 数据格式约定

- 所有时间字段为 RFC3339（含时区）。
- 任务/实例/Worker 的 `id` 为 PostgreSQL 自增 `BIGINT`；`execution_id` 为 UUID v4 字符串。
- `dag_json` 的 `edges` 使用 `from`/`to` 键名，`nodes` 使用 `name/command/args/timeout_seconds`。