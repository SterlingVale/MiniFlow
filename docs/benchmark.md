# MiniFlow 压测报告

本文档说明压测工具 `cmd/bench` 的用法、统计口径、在开发环境上的实测结果与瓶颈分析，以及如何在生产/高配服务器上复测。

## 1. 压测工具 `cmd/bench`

纯 Go 标准库实现，编译后是一个独立二进制（镜像内路径 `/app/bench`，Compose 里可 `docker compose run --rm --no-deps console /app/bench`，或直接 `./scripts/bench.sh`）。

### 1.1 工作流程

1. 通过 Console REST API 创建（或复用同名）压测任务 `miniflow-bench-<节点数>`：包含 `N` 个**全并行**节点（无依赖边），命令为 `/bin/true`，节点名 `n0000…`，`timeout_seconds=300`、`retry_limit=0`。
2. 并发 `C` 个协程调用 `POST /api/jobs/{id}/trigger`，同时计时触发耗时（`trigger_instances_per_sec`）。
3. 轮询每个实例直到终态（`GET /api/instances/{id}`），统计墙钟时间、成功/失败任务数、任务吞吐（`tasks_per_sec = 任务数 / wall_seconds`）、从实例 `started_at/finished_at` 得到的单任务进程耗时 P50/P99。
4. 在压测前后各抓取一次 Master `/metrics`，解析两个直方图桶的**差值**计算分位数：
   - `dispatch_queue_p50/p90/p99_ms`：来自 `scheduler_dispatch_latency_seconds`（任务入队 → 下发 gRPC 返回，含排队等待）；
   - `dispatch_step_p50/p90/p99_ms`：来自 `scheduler_dispatch_step_seconds`（单次下发处理：选 Worker + DB CAS + gRPC 调用，不含排队等待）。
5. 输出文本摘要 + JSON（`BENCH_OUT` 指定路径，或响应中打印），有失败任务时退出码 1；`dispatch_step P99 > 50ms` 仅打 warning 不改退出码。

### 1.2 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `CONSOLE_URL` | `http://127.0.0.1:8080` | Console 地址 |
| `METRICS_URL` | `http://127.0.0.1:8081/metrics` | **Active Master** 的 `/metrics` 地址（直方图来源；请确保指向当前 Leader） |
| `BENCH_NODES` | `100` | 每个实例的并行节点数 |
| `BENCH_INSTANCES` | `10` | 触发实例总数 |
| `BENCH_CONCURRENCY` | `8` | 触发并发度 |
| `BENCH_TIMEOUT_SEC` | `300` | 等待所有实例完成的超时 |
| `BENCH_OUT` | 空 | 结果 JSON 输出文件路径 |

### 1.3 统计口径说明

- 直方图差值分位数假设桶内均匀分布（线性插值），桶边界见 `internal/metrics/metrics.go`；样本量较小时分位数有离散误差，适合看数量级与趋势。
- `dispatch_queue_*` 包含排队，所以当 Worker 容量不足时它会变大，这是**预期行为**——它衡量的是"任务从入队到真正开始下发"的用户体感等待。
- 调度器自身延迟目标以 `dispatch_step_*` 的 P99 < 50ms 评判（见 README 与 design-notes §14）。
- 触发吞吐受 Console 转发与 Master 建实例事务（1 实例 = 1 个 PG 事务写入实例/边/节点）限制；任务吞吐受 Worker 执行速度与 Master 结算速度共同限制。

## 2. 实测环境

| 项 | 值 |
| --- | --- |
| 机器 | Linux 虚拟机，**2 vCPU / 4GB 内存**（共享宿主机，无独享 CPU） |
| 进程拓扑 | 1 × Master、1 × Worker、1 × Console（本地进程，无 Docker）、PostgreSQL 16、Redis 7 本机实例 |
| 构建 | Go 1.23，默认编译（无特殊优化标志） |
| Worker 配置 | `MAX_CONCURRENCY=64`、`DETECTOR_INTERVAL=2s`、心跳 2s / TTL 6s（测试用加速参数） |
| 基线任务 | 100 个 `/bin/true` 并行节点（每实例） |
| 运行方式 | `CONSOLE_URL=… METRICS_URL=… BENCH_NODES=… ./bench` |

> 说明：数据来自开发阶段 VM 沙箱环境（端口 28080/28081 等，用于规避代理占用），且为**同一会话内重复测量的结果**；共享虚拟机存在波动，**不代表生产服务器性能**。历史早期版本曾测到 `MAX_CONCURRENCY=4` 时 147.8 tasks/s、`MAX_CONCURRENCY=64` 时单实例 step P99 49.6ms，说明不同时刻的机器负载会让 step P99 在 50ms 附近摆动，以下以最近一轮可复现的测量为准。

## 3. 实测结果

### 3.1 汇总表（最近一轮重复测量）

| 场景 | 触发 | 任务吞吐（墙钟） | 任务进程耗时 P50 / P99 | 排队等待 P50 / P90 / P99 | 下发步骤 P50 / P90 / P99 | 判定 |
| --- | --- | --- | --- | --- | --- | --- |
| **轻载**：1 节点/实例 × 8 实例，并发 4（3 次热身后运行） | 8 实例 30~55ms（145.9~263.9 实例/s） | 30.8~35.5 tasks/s（墙钟 0.225~0.260s） | 5.4~10.0ms / 19.3~32.7ms | 17.5ms / 30.0ms / 48.0ms | **17.5ms / 30.0ms / 48.0ms** | ✅ PASS（P99<50ms；三次一致） |
| **轻载**：同上，冷启动第 1 次（进程刚启动） | 8 实例 201ms（39.8 实例/s） | 19.5 tasks/s（墙钟 0.409s） | 16.9ms / 91.1ms | 20.0ms / 130.0ms / 238.0ms | 20.0ms / 130.0ms / 238.0ms | ⚠️ 冷启动波动，P99 超阈值 |
| **单实例突发**：100 节点 × 1 实例（2 次） | 1 实例 10~17ms | 189.3~192.9 tasks/s（墙钟 0.518~0.528s；100/100 成功） | 11.3~16.2ms / 46.8~70.8ms | 203.8~254.9ms / 434.2~451.0ms / 493.4~495.1ms | 35.0~37.0ms / 54.5~64.3ms / **95.5~96.4ms** | ⚠️ step P99 超 50ms |
| **满载突发**：100 节点 × 10 实例 = 1000 任务，并发 8 | 10 实例 112ms（89.5 实例/s） | **188.9 tasks/s**（墙钟 5.293s；1000/1000 成功） | 19.0ms / 69.6ms | 2723.3ms / 4665.0ms / 5000.0ms | 39.8ms / 78.1ms / **98.8ms** | ⚠️ step P99 超 50ms（CPU 争用） |

满载突发场景 JSON 输出（`BENCH_OUT`）：

```json
{
  "job_id": 4,
  "job_name": "miniflow-bench-100",
  "nodes_per_instance": 100,
  "instances": 10,
  "concurrency": 8,
  "trigger_seconds": 0.112,
  "trigger_instances_per_sec": 89.5,
  "wall_seconds": 5.293,
  "tasks_total": 1000,
  "tasks_success": 1000,
  "tasks_failed": 0,
  "tasks_per_sec": 188.9,
  "task_duration_p50_ms": 19,
  "task_duration_p99_ms": 69.6,
  "dispatch_queue_p50_ms": 2723.3,
  "dispatch_queue_p90_ms": 4665,
  "dispatch_queue_p99_ms": 5000,
  "dispatch_queue_samples": 1000,
  "dispatch_step_p50_ms": 39.8,
  "dispatch_step_p90_ms": 78.1,
  "dispatch_step_p99_ms": 98.8,
  "dispatch_step_samples": 1000,
  "verdict": "DONE (warning): dispatch step P99 98.8ms exceeds 50ms target"
}
```

### 3.2 结论（如实陈述）

1. **正确性**：所有场景 100% 任务成功（1000/1000 SUCCESS、100/100 SUCCESS、8/8 SUCCESS），无重复/遗漏结算，测试与 `-race` 通过。
2. **调度延迟目标（P99 < 50ms）**：
   - 轻载（8 个单节点实例）稳定在 48ms，**达标**（3 次重复一致；冷启动首跑出现过 238ms 的抖动，属于进程/连接池预热与宿主机调度波动）；
   - 单实例 100 节点突发时 step P99 为 **95.5~96.4ms，未达标**；
   - 1000 任务瞬时突发时 step P99 为 **98.8ms，未达标**。
   - 原因分析见 §4：2 vCPU 上同时 fork 100 个进程本身就会打满 CPU，Master 的调度/DB/gRPC 处理与 Worker 子进程创建、PostgreSQL、Redis 争抢同一颗 CPU，导致单步处理耗时从轻载的 p50 17.5ms 升至突发时的 p50 ~35-40ms、p99 ~96ms。**在该 2 核测试机上，"P99<50ms" 目标只在轻载场景成立。**
3. **吞吐**：单 Worker 在本机实测端到端任务吞吐约 **190 tasks/s**（`MAX_CONCURRENCY=64`）；早期测得 `MAX_CONCURRENCY=4` 时 147.8 tasks/s，说明提升并发有效但受 CPU 限制收益递减。**"单 Master 1000 tasks/s"的目标未在本机得到端到端验证**：本机瓶颈在 Worker 侧每秒创建约 190~200 个 `/bin/true` 子进程即打满 2 vCPU，而非调度器队列/状态机逻辑；需要多核服务器 + 多 Worker 复测。
4. **排队等待**：1000 任务突发时 `dispatch_queue P99 = 5.0s`（p50 2.72s），是 1000 任务 ÷ ~190 tasks/s ≈ 5.3 秒执行容量的必然结果（Little's law），说明队列背压与容量控制按预期工作，不是延迟泄漏或死锁。

## 4. 瓶颈定位与已做的优化

| 现象 | 定位 | 处理 |
| --- | --- | --- |
| 初期突发吞吐仅 ~46 tasks/s | `dispatchOne` 无可用 Worker 时固定 sleep `NoWorkerBackoff=200ms`；任务完成释放 inflight 时不唤醒等待协程 | 引入 `wakeCh`（容量 1，`clearInflight` 成功后非阻塞唤醒）+ `waitForCapacity`（唤醒 / 25ms 短退避 / ctx 三选一）；默认 `NO_WORKER_BACKOFF` 200ms→25ms，`RETRY_BACKOFF` → 50ms。吞吐 46 → 147.8 tasks/s（当时 `MAX_CONCURRENCY=4`） |
| 突发时 step P99 ~96-99ms | 2 vCPU 上 64 并发 `/bin/true` 的 fork 打满 CPU；Master 调度协程（`DISPATCH_WORKERS` 默认 8）、PostgreSQL 提交 fsync、Redis SETNX 与 Worker 争抢 2 核，单次"选 Worker(Redis) + PG CAS 提交 + gRPC(Worker 准入 Redis SETNX)"被拉长到 35~40ms p50 | 非调度逻辑缺陷；轻载下 p50 17.5ms / p99 48ms 说明单步链路本身开销可接受。生产环境多核 + 分散部署 Master/Worker/PG 后可显著降低 |
| 为什么不再盲目加大并发 | 早期 `MAX_CONCURRENCY` 4→64 吞吐 147.8→~194 tasks/s（+31%），排队等待 p50 2.39s→2.53s；继续加并发只会增加 CPU 争用 | 容量规划建议：Worker 按 CPU 核数配置 `MAX_CONCURRENCY`（CPU 密集型短任务 ≈ 核数或 2×核数），IO 型任务可适当放大；短进程型 `/bin/true` 任务受进程创建速率限制最严重 |
| 压测发现 step 指标缺失 | 原有 `scheduler_dispatch_latency_seconds` 含排队等待，无法区分调度器自身延迟与容量等待 | 新增 `scheduler_dispatch_step_seconds` 直方图并接入 Grafana 与 bench |
| 轻载 step 仍有 ~17.5ms p50 | 下发步骤包含三次跨进程/存储往返：Master 读 Redis 心跳选 Worker、PG `PENDING→DISPATCHED` 提交（fsync）、gRPC 到 Worker 执行准入（Redis SETNX） | 可优化方向（未实现）：批量 CAS/批量下发、PG `synchronous_commit=off`（牺牲部分持久性）、Worker 准入键异步化、多 Master 分片。当前实现优先保证"先写 DB 再 RPC"的正确性 |

## 5. 如何在服务器上复测 / 达到更高吞吐

1. **部署**：`docker compose up -d --build`，按服务器核数调整 `.env` 中 `WORKER_MAX_CONCURRENCY`（如 16 核可设 16~32）；需要更多 Worker 时使用 K8s 示例（`deploy/k8s/miniflow.yaml`，每个 Pod 唯一 `WORKER_ID` 与稳定 `WORKER_ADVERTISE_ADDR`）或自行扩展 compose 的 worker 服务（注意修改服务名/`WORKER_ID`/端口）。
2. **基线**：`./scripts/bench.sh`（默认 `BENCH_NODES=100 BENCH_INSTANCES=10 BENCH_CONCURRENCY=8`）。`scripts/bench.sh` 中 `METRICS_URL` 指向 `master1:8081`，若 master1 当前是 Standby，请改为 Active 的地址（先查 `/internal/leader`）。
3. **用真实命令替代 `/bin/true`**：当前基线的主要开销是进程创建；若真实任务耗时更长（IO/网络/计算），Worker 吞吐由任务耗时决定，请用 `timeout_seconds` 足够大的真实任务测量。
4. **逐步加压**：先跑 `BENCH_INSTANCES=1,2,5,10,20` 找到 step P99 开始超过 50ms 的拐点，再结合 Grafana 看 Master CPU、PG 连接/写延迟、Worker `MAX_CONCURRENCY` 使用率，按瓶颈分别扩容 Worker（执行侧）或升级/拆分 Master（调度侧，后续可做批量 CAS/分片）。
5. **观察指标**：`scheduler_dispatch_total{result}` 中 `no_worker`（无可用 Worker 的等待次数）应随容量增加下降；`rpc_failed` 升高说明 Worker 拒绝/超时需查 `at_capacity` 或网络；`scheduler_db_write_rejected_total` 非零说明曾发生 Fencing 拒绝（发生了切主，属正常但应关注）。

> 如需在 CI 或文档中引用压测数字，请注明环境规格与命令；不要把本机的 189 tasks/s 或 step P99 99ms 当作所有环境的固定结论。