# MiniFlow · 轻量级分布式 DAG 任务调度平台

MiniFlow 是一个用 **Go + PostgreSQL + Redis + gRPC + Prometheus/Grafana** 实现的轻量级分布式 DAG 任务调度平台：支持任务定义（DAG + Cron/手动触发）、主备高可用（PostgreSQL Advisory Lock 选主 + Fencing Token 防脑裂）、Worker 心跳与任务级超时分离检测、任务失败重试与实例级级联取消、至少一次投递下的幂等结算，以及 Web 控制台与监控大盘。

整个项目完全容器化（多阶段 Dockerfile + `docker-compose.yml` 一键起全栈），可以直接部署到服务器。

---

## 功能特性

- **DAG 任务编排**：节点命令 + 依赖边（`from → to`），保存时使用 Kahn 算法做环检测；运行时由 `dag_edge + task_execution` 推导入度，不依赖持久化入度。
- **触发方式**：Cron（5 段标准表达式，Active Master 内嵌调度器每 15s 热加载）与手动触发（Console API → Active Master）。
- **Master 主备高可用**：
  - 选主：独立单连接 PG 会话持有 `pg_try_advisory_lock`，会话断开锁自动释放，Standby 每 1s 重试接管；
  - Fencing：当选后从 `fencing_token_seq` 取单调递增 Token 并推进 `leader_epoch`，**所有写路径**（实例/任务/Worker/实例收尾）都带 `fencing_token <= $token` 行级条件 + `leader_epoch` 行守卫，旧 Leader 被分区后的任何迟到写入都会被数据库拒绝 → 立即退位。
- **Worker 管理**：Worker 通过 Redis（`EX 30s`）与 PostgreSQL 双写心跳（含负载、CPU、内存）；Master 优先读 Redis 心跳做最小堆负载均衡（`Active/MaxConcurrency` 最低者优先），Redis 不可用时自动回退 PostgreSQL。
- **两类故障检测严格分离**：
  - 节点心跳 → 仅判断 Worker 存活（默认超时 30s），标记 `DEAD`，其上 `DISPATCHED/RUNNING` 任务漂移重试；
  - 任务超时 → 只看任务自身的 `timeout_seconds`（`RUNNING` 按 `started_at`、`DISPATCHED` 按 `dispatched_at`），超时判 `TIMEOUT` 并通知 Worker 杀进程组；长任务不会被心跳误杀。
- **任务隔离执行**：Worker 用 `exec.Command` 启动子进程并 `Setpgid` 独立进程组，超时/取消时 `SIGKILL` 整个进程组（含孙子进程）；日志截断保留最后 64KB 并上报落库。
- **至少一次 + 幂等结算**：ExecutionID 全局唯一（UUID + PG 唯一索引）；Master 下发先做 `PENDING → DISPATCHED` CAS 再发 gRPC；Worker 侧本地去重 + 结果补发（Redis SETNX 加速键可降级）；Master 上报处理全走状态机 CAS，重复上报不会产生二次副作用。**不宣称 exactly-once**。
- **重试与级联取消**：失败/超时任务在 `retry_count < retry_limit` 时由 SQL 原子判定重置为 `PENDING` 重新入队；预算耗尽则实例 `FAILED`，其余 `PENDING/DISPATCHED/RUNNING` 任务级联 `CANCELLED` 并通知对应 Worker 终止子进程。
- **崩溃恢复**：新 Master 当选后/任期内周期对账：修复中断的重试流转、按入度重建就绪队列、收尾全部成功的实例、失败实例级联取消。
- **Web 控制台**：无构建依赖的原生 JS SPA（内嵌进二进制），概览 / 任务定义（DAG 实时 SVG 预览 + 节点/依赖编辑）/ 实例记录（DAG 执行状态着色、任务明细、日志查看）/ Worker 监控 / 手动触发。
- **可观测性**：Prometheus 指标 + 预置 Grafana 大盘（吞吐、调度延迟、队列与解析耗时、HA/Leader 时间线、Worker 健康）+ 结构化 JSON 日志。
- **压测工具**：`cmd/bench` 一键压测并输出触发吞吐、任务吞吐、排队等待与纯下发步骤 P50/P90/P99。

---

## 架构总览

```mermaid
flowchart LR
    U[用户/浏览器] --> C[Console :8080<br/>REST API + Web UI]
    C -->|/internal/trigger| M1[Master1 Active :8081/:9090]
    C -.->|503 + X-Leader-Addr 重试| M2[Master2 Standby :8081/:9090]

    M1 <-->|advisory lock + fencing_token| PG[(PostgreSQL 16<br/>唯一真相源)]
    M2 <-->|Standby 每 1s 重试选主| PG
    M1 -->|心跳/负载缓存 · Leader 广播| R[(Redis 7<br/>易失缓存)]
    M2 --> R
    C --> R

    M1 -->|gRPC Dispatch/Cancel<br/>最小堆负载均衡| W1[Worker1 :9090]
    M1 --> W2[Worker2 :9090]
    M1 --> W3[Worker3 :9090]
    W1 -->|gRPC ReportTask| M1
    W2 -->|心跳 Redis+PG| R
    W2 --> PG

    P[Prometheus] -->|scrape /metrics| M1
    P --> M2
    P --> W1
    G[Grafana] --> P
```

**核心原则**

1. **PostgreSQL 是唯一状态真相源**：任务状态、实例、DAG 边、Worker 注册、Cron 定义都在 PG；Master 的内存队列可以随时丢弃并从 PG 重建。
2. **Redis 只做加速**：心跳缓存、负载视图、Leader 广播、幂等加速键；Redis 完全丢失时系统降级但不丢正确性（失败检测回退 PG，Worker 发现回退 PG，去重回退 PG 唯一索引 + CAS）。
3. **先写 DB，再发 RPC**：下发顺序 `CAS PENDING→DISPATCHED → gRPC Dispatch`，保证 Master 在两步之间宕机时任务仍以 `DISPATCHED` 留在 DB，由新 Master 的 Detector 超时兜底或 Worker 补发上报。
4. **所有状态变更都是 CAS + Fencing 守卫**：没有"读-改-写"裸更新。

---

## 快速开始（Docker Compose 一键部署）

前置要求：安装了 Docker 与 Docker Compose v2（Linux / macOS / Windows WSL 均可）。

```bash
git clone <your-repo-url> miniflow && cd miniflow

# 可选：自定义密码/端口
cp .env.example .env

# 构建镜像并启动全栈
docker compose up -d --build

# 查看状态
docker compose ps
```

启动后访问：

| 服务 | 地址 | 默认账号 |
| --- | --- | --- |
| Console Web 控制台 | http://localhost:8080 | 无 |
| Master1 HTTP（/metrics、/healthz、/internal/trigger） | http://localhost:18081 | - |
| Master2 HTTP（Standby） | http://localhost:18082 | - |
| Prometheus | http://localhost:19090 | - |
| Grafana | http://localhost:3000 | admin / miniflow |
| PostgreSQL | localhost:15432 | miniflow / miniflow |
| Redis | localhost:16379 | - |

> 端口可通过 `.env` 调整（`CONSOLE_PORT`、`MASTER1_HTTP_PORT`、`GRAFANA_PORT` 等），避免与本机端口冲突。

**一键冒烟验证**（前提：宿主机有 `curl` 和 `python3`）：

```bash
./scripts/smoke.sh http://127.0.0.1:8080
# 期望输出：>> SMOKE PASS (job #1, instance #1)
```

**体验 DAG 任务**：打开 http://localhost:8080 → 「任务定义」→「+ 新建任务」→ 页面已预填两节点 `extract → transform` 的示例 → 保存 → 点击「触发」→ 「实例记录」查看 DAG 执行状态与日志。

**体验高可用切换**：

```bash
docker compose stop master1          # 杀掉 Active Master
# 约 1~2 秒内 master2 自动接管（Token 递增）
curl -s http://localhost:18082/internal/leader
curl -s -X POST http://localhost:8080/api/jobs/1/trigger   # 由 Console 自动路由到新 Leader
docker compose start master1         # 原 Master 以 Standby 身份回归
```

**运行压测**：

```bash
./scripts/bench.sh
# 或：BENCH_NODES=100 BENCH_INSTANCES=10 BENCH_CONCURRENCY=8 ./scripts/bench.sh
```

**关闭**：`docker compose down`（加 `-v` 同时删除数据卷）。

### 部署到公网服务器时

- 只需要在安全组/防火墙开放 Console 端口（默认 8080）以及按需开放 18081/18082（管理/指标）或只让内网 Prometheus 抓取；PostgreSQL/Redis 默认端口映射仅供本机调试，生产建议去掉 `ports` 映射或绑定 `127.0.0.1`。
- 修改默认密码：`.env` 中 `POSTGRES_PASSWORD`、`GRAFANA_PASSWORD`。
- 更多细节（扩容 Worker、备份恢复、裸机部署、K8s 参考）见 [docs/deployment.md](docs/deployment.md)。

---

## 裸机 / 本地开发

依赖：Go 1.23+（`go.mod` 声明 1.22+）、PostgreSQL 14+、Redis 6+。

```bash
# 1) 准备 PostgreSQL 与 Redis（示例使用 Docker）
docker run -d --name mf-pg  -e POSTGRES_USER=miniflow -e POSTGRES_PASSWORD=miniflow -e POSTGRES_DB=miniflow -p 5432:5432 postgres:16-alpine
docker run -d --name mf-redis -p 6379:6379 redis:7-alpine

# 2) 编译
make build          # 产物在 bin/{master,worker,console,bench}

# 3) 启动 Master（首次启动自动执行内嵌迁移）
PG_DSN="postgres://miniflow:miniflow@127.0.0.1:5432/miniflow?sslmode=disable" \
REDIS_ADDR=127.0.0.1:6379 MASTER_ID=master1 \
GRPC_LISTEN=:9090 HTTP_LISTEN=:8081 ./bin/master &

# 4) 启动 Worker
PG_DSN="postgres://miniflow:miniflow@127.0.0.1:5432/miniflow?sslmode=disable" \
REDIS_ADDR=127.0.0.1:6379 WORKER_ID=worker1 WORKER_ADVERTISE_ADDR=127.0.0.1:9091 \
GRPC_LISTEN=:9091 METRICS_LISTEN=:9092 MASTER_ADDRS=127.0.0.1:9090 ./bin/worker &

# 5) 启动 Console
PG_DSN="postgres://miniflow:miniflow@127.0.0.1:5432/miniflow?sslmode=disable" \
REDIS_ADDR=127.0.0.1:6379 HTTP_LISTEN=:8080 MASTER_HTTP_ADDRS=127.0.0.1:8081 ./bin/console &
```

所有环境变量见 [.env.example](.env.example)，完整列表见 [docs/deployment.md](docs/deployment.md)。

### 运行测试

```bash
make test-unit        # 单元测试：DAG 环检测、调度队列、Worker 负载堆、Runner 超时杀进程组等
make test             # 全部测试（未设置集成环境变量时集成/端到端测试自动跳过）

# 集成与端到端测试（需要真实 PG + Redis）
export MINIFLOW_TEST_PG_DSN="postgres://postgres@127.0.0.1:55432/miniflow?sslmode=disable"
export MINIFLOW_TEST_REDIS_ADDR="127.0.0.1:56379"
go test -race -count=1 ./...
```

测试覆盖场景见 [docs/testing.md](docs/testing.md)。

---

## 压测结果摘要

压测工具 `cmd/bench` 通过 Console REST API 创建 `N` 节点全并行基准任务并并发触发 `M` 个实例，抓取 Master Prometheus 直方图前后差值估算 P50/P90/P99。以下是在一台 **2 vCPU / 4GB 的 Linux 测试机（单 Master + 单 Worker，Worker `MAX_CONCURRENCY=64`，任务为 `/bin/true`）** 上的实测结果（同一会话内重复测量）：

| 场景 | 触发 | 任务吞吐 | 排队等待（入队→下发）P50 / P99 | **下发步骤（选 Worker + CAS + gRPC，不含排队）P50 / P90 / P99** | 结论 |
| --- | --- | --- | --- | --- | --- |
| 轻载：1 节点/实例 × 8 实例，并发 4（3 次重复） | 145.9~263.9 实例/s | 30.8~35.5 tasks/s（墙钟 0.225~0.260s） | 17.5ms / 48.0ms | 17.5ms / 30.0ms / **48.0ms** | ✅ P99 < 50ms（冷启动首跑曾出现 238ms 抖动） |
| 单实例突发：100 节点 × 1 实例（2 次） | 10~17ms | 189.3~192.9 tasks/s（墙钟 0.518~0.528s） | 203.8~254.9ms / 493.4~495.1ms | 35.0~37.0ms / 54.5~64.3ms / **95.5~96.4ms** | ⚠️ 超 50ms 目标 |
| 满载突发：100 节点 × 10 实例 = 1000 任务，并发 8 | 112ms（89.5 实例/s） | 188.9 tasks/s（墙钟 5.293s，1000/1000 成功） | 2723.3ms / 5000.0ms | 39.8ms / 78.1ms / **98.8ms** | ⚠️ 超 50ms 目标，见下分析 |

**如实说明**：

- 调度纯下发步骤在轻载下达到 P99 < 50ms 目标（48.0ms）；在 100 节点单实例和 1000 任务突发时 P99 约 95~99ms，**未达标**。原因是 2 vCPU 上 64 并发 `/bin/true` 子进程创建打满 CPU，Master 调度/PG 提交/gRPC 与 Worker、PostgreSQL、Redis 争抢同一颗 CPU（单步 p50 从轻载 17.5ms 升到约 35~40ms），并非队列/状态机逻辑问题。
- 本机实测端到端任务吞吐约 190 tasks/s（受进程创建速率限制），**未在本机复现"单 Master 1000 tasks/s"的端到端数字**；1000 任务突发时排队等待 P99 5.0s 是 Worker 执行容量饱和的必然结果（Little's law）。压测方法与调优建议见 [docs/benchmark.md](docs/benchmark.md)，请在多核服务器上按同样方法复测。

---

## 项目结构

```text
.
├── cmd/
│   ├── master/main.go        # Master 进程入口（选主 + 调度 + 检测 + 恢复 + HTTP/gRPC）
│   ├── worker/main.go        # Worker 进程入口（gRPC 服务 + 心跳 + 执行器 + 上报）
│   ├── console/main.go       # Console 进程入口（Web UI + REST API）
│   └── bench/main.go         # 端到端压测工具
├── internal/
│   ├── master/
│   │   ├── election/         # PG advisory lock 选主、Fencing Token、租约续期
│   │   ├── dag/              # DAG 解析/校验/环检测（Kahn）
│   │   ├── scheduler/        # 内存队列、最小堆负载均衡、CAS 下发、上报结算、级联取消
│   │   ├── detector/         # Failure Detector（心跳超时 vs 任务超时分离）
│   │   ├── recovery/         # Recovery Manager（启动恢复 + 周期对账）
│   │   ├── master.go         # 任期管理、Cron 调度、跨组件编排
│   │   └── http.go           # /healthz /readyz /metrics /internal/leader /internal/trigger
│   ├── worker/
│   │   ├── runner/           # 子进程执行器（Setpgid 进程组 + SIGKILL + 日志截断）
│   │   ├── heartbeat/        # 心跳循环（Redis + PG + CPU/内存采集）
│   │   ├── reporter/         # 任务状态上报（RUNNING / 终态）
│   │   └── worker.go         # Worker 运行时（gRPC Dispatch/Cancel、幂等门、优雅退出）
│   ├── store/                # PostgreSQL 访问层（pgxpool、CAS、Fencing 守卫、迁移）
│   ├── cache/                # Redis 封装（心跳、Leader 广播、幂等加速键，全部可降级）
│   ├── rpc/                  # gRPC 服务端/客户端池/Reporter + pb 生成代码
│   ├── metrics/              # Prometheus 指标定义
│   ├── console/              # Console REST API 实现
│   ├── config/               # 环境变量配置
│   └── logging/              # slog JSON 日志
├── api/proto/miniflow/v1/miniflow.proto   # gRPC 协议定义
├── migrations/               # 内嵌 SQL 迁移（go:embed，启动自动执行）
├── web/                      # 内嵌静态前端（index.html / app.js / style.css）
├── deploy/
│   ├── prometheus/prometheus.yml
│   ├── grafana/              # 数据源/大盘 provisioning + 预置 dashboard JSON
│   └── k8s/miniflow.yaml     # Kubernetes 部署参考
├── docs/                     # 架构、API、设计取舍/面试问答、测试、压测、部署文档
├── scripts/                  # smoke.sh / bench.sh
├── Dockerfile / docker-compose.yml / Makefile / .env.example
└── .github/workflows/ci.yml  # CI：gofmt + vet + race 测试（带 PG/Redis service）+ docker build
```

---

## 文档导航

- [docs/architecture.md](docs/architecture.md) — 架构设计、数据模型、状态机、调度/故障/恢复流程、Fencing 细节
- [docs/api.md](docs/api.md) — Console REST API、Master 内部 HTTP、gRPC 接口、错误语义
- [docs/design-notes.md](docs/design-notes.md) — 关键设计取舍、故障场景推演、面试问答（为什么这么设计）
- [docs/testing.md](docs/testing.md) — 测试策略、用例清单、环境变量、CI 说明
- [docs/benchmark.md](docs/benchmark.md) — 压测工具用法、结果、瓶颈分析与调优建议
- [docs/deployment.md](docs/deployment.md) — Docker Compose 部署、环境变量、扩容、备份、K8s、排障

## License

[MIT](LICENSE)