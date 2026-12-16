# MiniFlow 测试说明

> 以下命令均在仓库根目录执行（`cd MiniFlow`）。需要 Go 1.23+。

## 1. 测试分层

| 层级 | 位置 | 依赖 | 说明 |
| --- | --- | --- | --- |
| 单元测试 | `internal/master/dag`、`internal/master/scheduler`、`internal/worker/runner` | 无（Runner 测试为 `//go:build unix`） | 纯逻辑/进程内测试，默认 `go test ./...` 即运行 |
| 存储层集成测试 | `internal/integration/store_test.go` | 真实 PostgreSQL + Redis | 验证 CAS 并发、Fencing、重试预算、入度推导、级联取消、心跳/孤儿/超时扫描、Job CRUD |
| 端到端测试 | `internal/integration/e2e_test.go` | 真实 PG + Redis + 真实 Master/Worker 进程内启动 + httptest Console | 验证完整链路：Console API → 触发 → 调度 → Worker 执行 → 日志/概览/Worker 列表 → 主备切换 → Worker 故障重试 |

集成与端到端测试通过环境变量启用，**未设置时自动 `t.Skip`**，因此普通 `go test ./...` 在无 PG/Redis 的机器上也能通过：

| 环境变量 | 作用 |
| --- | --- |
| `MINIFLOW_TEST_PG_DSN` | 测试用 PostgreSQL DSN（测试会 `TRUNCATE` 业务表并重置 `leader_epoch` / `fencing_token_seq`，**请使用独立的测试库**，不要指向生产库） |
| `MINIFLOW_TEST_REDIS_ADDR` | 测试用 Redis 地址（`host:port`） |

## 2. 运行方式

### 2.1 只用 Docker 起依赖（推荐）

```bash
docker run -d --name mf-test-pg \
  -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=miniflow_test \
  -p 55432:5432 postgres:16-alpine

docker run -d --name mf-test-redis -p 56379:6379 redis:7-alpine

export MINIFLOW_TEST_PG_DSN="postgres://postgres:postgres@127.0.0.1:55432/miniflow_test?sslmode=disable"
export MINIFLOW_TEST_REDIS_ADDR="127.0.0.1:56379"

# 跑全部测试（含竞态检测）
go test -race -count=1 -timeout 10m ./...

# 或者在 docker compose 栈已启动时复用 compose 内的 PG/Redis（测试库需单独创建）
# docker compose exec postgres createdb -U miniflow miniflow_test
# export MINIFLOW_TEST_PG_DSN="postgres://miniflow:miniflow@127.0.0.1:15432/miniflow_test?sslmode=disable"
# export MINIFLOW_TEST_REDIS_ADDR="127.0.0.1:16379"
```

> 集成测试会互相 `TRUNCATE` 共享库表，Go 默认同包测试串行执行（不调用 `t.Parallel()`），无需额外加 `-p 1`；如自行增加了并行测试，请改用独立 schema/数据库。

### 2.2 只跑某一层

```bash
# 单元测试（不需要 PG/Redis）
go test -count=1 ./internal/master/dag/... ./internal/master/scheduler/... ./internal/worker/runner/...

# 只跑存储层集成
go test -count=1 -v ./internal/integration -run 'TestStore'

# 只跑端到端
go test -count=1 -v -timeout 5m ./internal/integration -run 'TestE2E'

# 查看竞态
go test -race -count=1 ./internal/master/... ./internal/worker/... ./internal/integration/...
```

### 2.3 静态检查与构建

```bash
gofmt -l .          # 期望无输出
go vet ./...
go build ./...
make build          # 产物 bin/{master,worker,console,bench}
```

### 2.4 真实进程冒烟与压测

```bash
# Docker Compose 全栈启动后
./scripts/smoke.sh            # 创建 3 节点链式 DAG → 触发 → 等待 SUCCESS → 校验日志与 Worker 在线 → SMOKE PASS
./scripts/bench.sh            # 100 节点 × 10 实例，并发 8（可调 BENCH_NODES / BENCH_INSTANCES / BENCH_CONCURRENCY）

# 裸机进程：先按 README 启动 master/worker/console，再
# 编译 bench：go build -o bin/bench ./cmd/bench
# CONSOLE_URL=http://127.0.0.1:8080 METRICS_URL=http://127.0.0.1:8081/metrics ./bin/bench
```

> 冒烟/压测会向当前库里创建真实的任务定义与实例；测试集成测试前请先停掉常驻进程（或使用不同的数据库）。

## 3. 用例清单

### 3.1 单元测试

**`internal/master/dag/dag_test.go`**
- `TestParseDiamond`：菱形 DAG 解析 → 4 条边，拓扑序满足依赖；
- `TestBuildValidationErrors`：空节点、非法节点名、重名节点、未知边端点、自环、重复边、多节点环等错误信息；
- `TestParseRejectsUnknownFields`：未知 JSON 字段被拒绝（防止拼写错误静默失效）；
- `TestTopologicalOrderStable`：同层节点输出顺序确定；
- `TestZeroIndegreeAllParallel`：无边 DAG 全部节点入度为 0，可并行触发。

**`internal/master/scheduler/queue_test.go`**
- `TestQueueDedupAndPop`：同一 ExecutionID 重复入队只保留一份；
- `TestQueuePopCanceledContext`：ctx 取消时 Pop 立即返回；
- `TestQueuePushFullRespectsContext`：队列满时 Push 阻塞并尊重 ctx 取消（背压）；
- `TestQueueNilTask`：nil 任务的边界处理。

**`internal/master/scheduler/workerpool_test.go`**
- `TestPickLeastLoadedWorker`：按 `Active/MaxConcurrency` 选最低负载（含交叉相乘边界）；
- `TestPickLeastLoadedWorkerTieBreak`：负载率相同按 Active、再按 WorkerID 字典序；
- `TestPickLeastLoadedWorkerNoneAvailable`：无候选/全部满载返回 nil；
- `TestWorkersToCandidatesAddsInflight`：候选负载 = Worker 上报 Active + Master 本地 inflight，过滤空地址。

**`internal/worker/runner/runner_test.go`**（`//go:build unix`）
- `TestRunnerSuccessAndLogs`：成功执行、stdout/stderr 被捕获；
- `TestRunnerFailureExitCode`：非 0 退出码 → FAILED，消息含退出码；
- `TestRunnerStartFailure`：命令不存在 → FAILED；
- `TestRunnerTimeoutKillsProcessGroup`：超时 `SIGKILL` 进程组，**验证孙子进程（后台 sleep）已死亡**；
- `TestRunnerCancel`：取消运行中任务，立即结束；
- `TestRunnerDuplicateRunningAndCapacity`：运行中重复提交返回 Duplicate；超过并发上限返回 at capacity；
- `TestRunnerDuplicateFinishedReplaysResult`：已完成任务（TTL 内）重复提交 → Duplicate 且补发结果；
- `TestRunnerShutdownCancelsRunning`：Shutdown 取消全部运行中任务并等待退出。

### 3.2 集成测试（`internal/integration/store_test.go`）

- `TestStoreCASConcurrentTerminalTransition`：24 个并发协程对同一任务做终态 CAS，只有 1 个 `Applied`，其余 Conflict，最终 `version=3`；
- `TestStoreRetryBudgetConcurrent`：`retry_limit=1` 时 12 个并发重试申请只有 1 个生效，预算耗尽后返回 Conflict 且状态保持 RUNNING；
- `TestStoreFencingRejectsStaleLeader`：`leader_epoch` 从 5 推进到 10 后，旧 Token 对全部状态（含从未被新 Leader 触碰的 PENDING 行）的写都返回 `Fenced`；新 Token 10 成功；
- `TestStoreDerivedIndegreeAndReadyQueue`：依赖入度由 `dag_edge + task_execution` 即时推导，父节点全部 SUCCESS 后 `ListReadyChildren` 返回子节点；
- `TestStoreInstanceFailureCascade`：`FailInstance` 将实例置 FAILED，所有 `PENDING/DISPATCHED/RUNNING` 任务级联 `CANCELLED`，已 `SUCCESS` 的任务不受影响，并返回需通知 Cancel 的 Worker；
- `TestStoreWorkerHeartbeatDeadAndOrphanTasks`：心跳过期 Worker 被标记 `DEAD`；其上的活跃任务被识别为孤儿；
- `TestStoreTaskTimeoutScan`：`ListTimedOutTasks` 只按任务自身 `timeout_seconds` 与 `dispatched_at/started_at` 计算，不依赖 Worker 心跳；
- `TestStoreJobCRUD`：任务定义的创建、查询、更新、删除与"有实例禁止删除"保护。

### 3.3 端到端测试（`internal/integration/e2e_test.go`）

- `TestE2E_ConsoleDAGTriggerAndFailover`
  1. Console 非法输入：成环 DAG → 400；非法 cron → 400；
  2. 创建 diamond DAG → 触发 → 轮询至实例 `SUCCESS`，4 个任务全部成功、4 条边、日志落库、overview 统计正确、workers 列表在线、静态首页可访问；
  3. 有实例的任务删除 → 409；禁用后触发 → 409；
  4. Standby Master 的 `/internal/trigger` → 503；
  5. 停掉 master1 → master2 在选举超时内接管，`fencing_token` 递增；Console 再触发成功，新实例记录的 `fencing_token` 等于新 Token。
- `TestE2E_WorkerFailureRetryOnAnotherWorker`
  - 启动两个 Worker，任务脚本写 marker 文件；任务开始后杀掉执行它的 Worker（SIGKILL）→ Detector 发现心跳超时并标 `DEAD` → 任务在另一个 Worker 上重试成功（`retry_count=1`，实例 `SUCCESS`）。验证"Worker 故障 → 任务漂移重试 → 最终成功"链路。

### 3.4 真实进程冒烟（`scripts/smoke.sh`）

对通过 Docker Compose 或裸机启动的真实进程栈执行：健康检查 → 创建 3 节点链式 DAG → 触发 → 轮询 SUCCESS → 校验 `extract-ok` 日志落库 → 校验至少 1 个 ALIVE Worker → 输出 `SMOKE PASS`。

开发过程中还以真实进程（master + worker 编译产物）手工验证过：diamond DAG 全成功与日志落库、失败重试（`retry_limit=1` 重试一次后 FAILED）、节点超时（`timeout_seconds=2` → `TIMEOUT`）；并跑过 1000 任务突发压测（见 [benchmark.md](benchmark.md)）。

## 4. CI（GitHub Actions）

`.github/workflows/ci.yml` 定义两个 Job：

1. **test**（`ubuntu-latest`）：
   - Services：`postgres:16-alpine`（user/password/db = `miniflow/miniflow/miniflow_test`，端口 5432）、`redis:7-alpine`（6379），均带 healthcheck；
   - Steps：`actions/checkout@v4` → `actions/setup-go@v5`（`go-version-file: go.mod`）→ `gofmt -l .` 检查 → `go vet ./...` → 构建四个二进制 → `go test -race -count=1 -timeout 10m ./...`（环境变量注入测试 DSN 与 Redis 地址，集成/端到端测试全量运行）。
2. **docker**（依赖 test）：`docker build -t miniflow:ci .` 与 `docker compose config -q` 校验 compose 文件。

## 5. 测试设计要点

- **不 mock 数据库**：CAS、Fencing、重试预算的正确性依赖 PG 行锁与事务语义，mock 只能测出"代码路径"而测不出并发正确性，因此关键不变量用真实 PG 并发测试覆盖。
- **时间参数可注入**：Master 的选举重试/Keepalive/LeaderTTL/Detector/Reconcile/CronReload 间隔、Worker 心跳间隔/TTL、Runner 超时均由配置注入，端到端测试用毫秒级参数加快执行、避免长 sleep。
- **独立端口**：e2e 测试动态申请本地空闲端口（`freeAddr`），Console 用 `httptest.Server`，可并行于已有本地服务（但不要与同一测试库上的其它测试并行）。
- **竞态检测**：本地与 CI 均以 `-race` 运行；`go test -race` 在 master / worker / integration 包上无数据竞争。
- **已知限制**：e2e 测试依赖时序参数（Detector 250ms/心跳 2s/TTL 6s），在极端负载的 CI 机器上可能变慢但不应失败；如遇偶发超时可单独重跑该测试并查看日志中的轮询等待。