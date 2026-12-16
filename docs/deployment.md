# MiniFlow 部署指南

MiniFlow 以容器化为主：一个多阶段构建的镜像同时包含 `master / worker / console / bench` 四个二进制（`/app/...`），`docker-compose.yml` 可一键拉起完整栈（PostgreSQL + Redis + 双 Master 主备 + 3 Worker + Console + Prometheus + Grafana）。也支持裸机进程部署或 Kubernetes（参考 `deploy/k8s/miniflow.yaml`）。

---

## 1. Docker Compose 一键部署（推荐）

### 1.1 前置条件

- Docker Engine 20.10+，Docker Compose v2（`docker compose version`）。
- 服务器建议 ≥ 2 vCPU / 4GB（含监控栈）；生产请为 Worker 留出与任务匹配的 CPU/内存。
- 可访问 Docker 镜像仓库（需要拉取 `golang:1.23-alpine`、`alpine:3.20`、`postgres:16-alpine`、`redis:7-alpine`、`prom/prometheus:v2.54.1`、`grafana/grafana:11.2.2`）。国内网络可先在 Docker daemon 配置 registry mirror，或为 `Dockerfile` 的 `golang:1.23-alpine` / `alpine:3.20` 及 compose 中各镜像加上你的镜像源前缀。

### 1.2 启动

```bash
git clone <your-repo-url> miniflow && cd miniflow
cp .env.example .env        # 可选；修改密码与宿主机端口
docker compose up -d --build
docker compose ps           # 等待各服务 healthy
```

首次启动流程：`master1` 等待 PostgreSQL 健康后自动执行内嵌迁移（`RUN_MIGRATIONS=true`）→ 抢占 advisory lock 当选 Active、领取 Fencing Token 1 → 写 Redis Leader 广播；`master2` 为 Standby（`RUN_MIGRATIONS=false`，每 1s 重试选主）；`worker1..3` 向 PG/Redis 写心跳并向 Master 注册；`console` 启动 Web UI 与 REST API。

### 1.3 访问端口

| 服务 | 容器端口 | 宿主机默认端口 | `.env` 变量 | 说明 |
| --- | --- | --- | --- | --- |
| Console Web/API | 8080 | **8080** | `CONSOLE_PORT` | 浏览器访问入口 |
| Master1 HTTP | 8081 | 18081 | `MASTER1_HTTP_PORT` | `/healthz` `/readyz` `/metrics` `/internal/*` |
| Master2 HTTP | 8081 | 18082 | `MASTER2_HTTP_PORT` | 同上（Standby 时 `/readyz` 503） |
| Prometheus | 9090 | 19090 | `PROMETHEUS_PORT` | 抓取 master1/2、worker1/2/3 |
| Grafana | 3000 | 3000 | `GRAFANA_PORT` | 默认 admin / `GRAFANA_PASSWORD`（miniflow） |
| PostgreSQL | 5432 | 15432 | `POSTGRES_PORT` | 仅调试用，生产建议去掉映射或绑定 127.0.0.1 |
| Redis | 6379 | 16379 | `REDIS_PORT` | 同上 |
| Master gRPC | 9090 | 不映射 | — | 仅 compose 内网（Worker/Console 访问） |
| Worker gRPC / metrics | 9090 / 9091 | 不映射 | — | 仅 compose 内网 |

Grafana 首次启动已预置 Prometheus 数据源与仪表盘（`MiniFlow` 文件夹 → `MiniFlow Overview`，也是默认首页），无需手工导入。

### 1.4 验证

```bash
./scripts/smoke.sh http://127.0.0.1:8080
# >> SMOKE PASS (job #1, instance #1)

curl -s http://127.0.0.1:18081/internal/leader      # is_leader=true
curl -s http://127.0.0.1:18082/internal/leader      # is_leader=false
curl -s http://127.0.0.1:8080/api/overview          # stats + leader
curl -s http://127.0.0.1:18081/metrics | grep scheduler_is_leader   # 1
```

### 1.5 高可用演练

```bash
# 1) 杀掉 Active
docker compose stop master1
sleep 3
curl -s http://127.0.0.1:18082/internal/leader     # 期望 is_leader=true，fencing_token 递增为 2
curl -s -X POST http://127.0.0.1:8080/api/jobs/1/trigger   # Console 自动路由到新的 Active

# 2) 原 Master 回归成为 Standby
docker compose start master1
sleep 3
curl -s http://127.0.0.1:18081/internal/leader     # is_leader=false

# 3) Worker 故障转移：杀掉正在执行任务的 Worker（或直接 docker compose kill worker1），
#    任务会在 WORKER_TIMEOUT（默认 30s）+ Detector 周期（5s）后被漂移到其它 Worker 重试。
docker compose kill worker1

# 4) 查看日志
docker compose logs -f master1 master2 worker1 console
```

### 1.6 扩容 Worker

compose 中每个 Worker 服务的 `WORKER_ID` 与 `WORKER_ADVERTISE_ADDR` 是固定的（`worker1:9090` 等），直接 `docker compose up --scale worker1=3` 会导致多个容器使用同一 ID/地址，**不要这样扩**。扩 Worker 的方法：

1. 在 `docker-compose.yml` 中复制 `worker2`/`worker3` 段落，改成唯一服务名（如 `worker4`）并修改 `WORKER_ID`、`WORKER_HOSTNAME`、`WORKER_ADVERTISE_ADDR=worker4:9090`，并加到 Prometheus 抓取列表；然后 `docker compose up -d worker4`。
2. 或把 Worker 部署到其它服务器（见 §3 独立 Worker 节点），设置唯一 `WORKER_ID`、可达的 `WORKER_ADVERTISE_ADDR=<该机器IP>:9090`、`MASTER_ADDRS=master1:9090,master2:9090`（或宿主机 IP:端口），并且能访问 PG_DSN 与 Redis。
3. 单机调大单 Worker 并发：调整 `.env` 中 `WORKER_MAX_CONCURRENCY`（默认 8）后 `docker compose up -d worker1 worker2 worker3`。

### 1.7 停止与清理

```bash
docker compose down          # 停止并移除容器，保留数据卷（pgdata/promdata/grafanadata）
docker compose down -v       # 同时删除数据卷（会清空所有任务/实例/监控数据）
```

---

## 2. 环境变量参考

### 2.1 通用

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PG_DSN` | compose 内自动注入 | PostgreSQL DSN，如 `postgres://user:pass@host:5432/miniflow?sslmode=disable` |
| `REDIS_ADDR` | compose 内自动注入 | Redis 地址 `host:port` |
| `REDIS_PASSWORD` | 空 | Redis 密码（可选） |
| `REDIS_DB` | `0` | Redis DB 编号 |
| `LOG_LEVEL` | `info` | `debug / info / warn / error` |

### 2.2 Master（`/app/master`）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `MASTER_ID` | `master`（建议显式设置） | Master 唯一标识，用于选主 holder 与日志 |
| `GRPC_LISTEN` | `:9090` | gRPC 监听地址 |
| `GRPC_ADVERTISE` | =`GRPC_LISTEN` | 注册/复制给 Worker 的 gRPC 地址（跨容器必须写可达的服务名/IP:端口，如 `master1:9090`） |
| `HTTP_LISTEN` | `:8081` | 管理 HTTP 监听地址 |
| `HTTP_ADVERTISE` | =`HTTP_LISTEN` | Redis 广播给 Console 的 HTTP 地址（如 `master1:8081`） |
| `RUN_MIGRATIONS` | `true` | 启动时执行内嵌 SQL 迁移（advisory lock 保护、幂等）；多 Master 时任选其一为 true 即可 |
| `ELECTION_LOCK_ID` | `0` | 0 表示使用默认 `0x4D696E69`；多套 MiniFlow 共用同一 PG 集群时用不同值隔离选主 |
| `ELECTION_RETRY_INTERVAL` | `1s` | Standby 重试选主间隔 |
| `KEEPALIVE_INTERVAL` | `2s` | Active 锁连接保活间隔 |
| `LEADER_TTL` | `10s` | Leader 广播 TTL（Redis） |
| `DETECTOR_INTERVAL` | `5s` | Failure Detector 扫描周期 |
| `WORKER_TIMEOUT` | `30s` | Worker 心跳超时阈值（超过判 DEAD） |
| `DISPATCH_WORKERS` | `8` | 调度下发协程数 |
| `DISPATCH_TIMEOUT` | `3s` | 单次 gRPC Dispatch 超时 |
| `NO_WORKER_BACKOFF` | `25ms` | 无可用 Worker 容量时的重试退避 |
| `RETRY_BACKOFF` | `50ms` | 下发失败/RPC 回滚后的重试入队延迟 |
| `QUEUE_CAPACITY` | `20000` | 内存队列容量（满则触发任务入队阻塞背压） |
| `RECONCILE_INTERVAL` | `10s` | Recovery 周期对账间隔 |
| `CRON_RELOAD_INTERVAL` | `15s` | Cron 任务定义热加载间隔 |
| `DISABLE_CRON` | `false` | 关闭 Cron 调度（调试/压测用） |
| `DISABLE_INITIAL_RECOVER` | `false` | 关闭当选后的首次启动恢复（压测用，生产保持 false） |

### 2.3 Worker（`/app/worker`）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `WORKER_ID` | 主机名 | Worker 唯一标识；同一集群内不可重复 |
| `WORKER_HOSTNAME` | =`WORKER_ID` | 展示用主机名 |
| `WORKER_ADVERTISE_ADDR` | `<hostname>:<GRPC端口>` | Master 下发任务用的可达 gRPC 地址；**容器/多机部署必须显式设置** |
| `GRPC_LISTEN` | `:9090` | Worker gRPC 监听 |
| `METRICS_LISTEN` | `:9091` | 指标与 `/healthz` 监听；设为 `off`/`-`/`none` 关闭 |
| `MASTER_ADDRS` | `master:9090` | 逗号分隔的 Master gRPC 地址列表（主备都填，Worker 自动跟随 Leader） |
| `MAX_CONCURRENCY` | `4` | 单 Worker 最大并发执行任务数（子进程数） |
| `HEARTBEAT_INTERVAL` | `10s` | 心跳间隔（任务开始/结束时还会额外立即心跳） |
| `HEARTBEAT_TTL` | `30s` | Redis 心跳键过期时间；需明显大于 `HEARTBEAT_INTERVAL` |
| `WORK_DIR` | `/tmp/miniflow-worker` | 任务子进程工作目录（启动时自动创建） |
| `MAX_LOG_BYTES` | `65536` | 任务 stdout/stderr 尾部日志保留上限（字节） |

> 注意：`WORKER_TIMEOUT`（Master 侧）应 > `HEARTBEAT_TTL` > `HEARTBEAT_INTERVAL`，默认 30s > 30s > 10s（TTL 到期前 Worker 会多次续期；如网络抖动大可把 `WORKER_TIMEOUT` 调到 45s）。

### 2.4 Console（`/app/console`）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `HTTP_LISTEN` | `:8080` | Web UI + REST API 监听 |
| `MASTER_HTTP_ADDRS` | `master1:8081,master2:8081` | 触发转发的候选 Master HTTP 地址（逗号分隔） |

### 2.5 Bench（`/app/bench`）

见 [benchmark.md](benchmark.md)。`CONSOLE_URL`、`METRICS_URL`、`BENCH_NODES`、`BENCH_INSTANCES`、`BENCH_CONCURRENCY`、`BENCH_TIMEOUT_SEC`、`BENCH_OUT`。

---

## 3. 生产部署建议

### 3.1 安全加固

- **Console 无鉴权**：MiniFlow Console 面向内网/演示场景，不含登录与权限控制。公网部署请在前面加一层带认证的反向代理（Nginx + Basic Auth / OAuth2 Proxy / 内网 VPN），并启用 HTTPS。不要将 Console 直接裸露到公网。
- **修改默认密码**：`.env` 中 `POSTGRES_PASSWORD`、`GRAFANA_PASSWORD`。
- **端口暴露**：只开放 Console（及必要的 Master 管理端口给内网 Prometheus）。生产建议把 compose 中 postgres/redis 的 `ports` 去掉（仅容器网络内使用），或用防火墙限制只能本机/内网访问。
- **最小权限**：镜像以非 root 用户 `miniflow`（uid 10001）运行。任务子进程同样以该用户执行；需要更高权限或访问宿主机资源时请使用独立 Worker 节点并自行评估风险。
- **任务命令即代码**：能在 Console 创建任务的人可以在 Worker 上执行任意命令，请限制 Console 访问权限。

### 3.2 独立部署 Worker 到其他机器

Worker 只需要：能访问 PG（写心跳）、Redis（写心跳缓存；不可用可降级）、两个 Master 的 gRPC 端口、并且自己的 `WORKER_ADVERTISE_ADDR` 能被 Master 访问。示例：

```bash
docker run -d --name miniflow-worker --restart unless-stopped \
  -e PG_DSN="postgres://miniflow:<pwd>@<pg-host>:5432/miniflow?sslmode=disable" \
  -e REDIS_ADDR="<redis-host>:6379" \
  -e WORKER_ID="worker-bj-1" -e WORKER_HOSTNAME="bj-1" \
  -e WORKER_ADVERTISE_ADDR="<本机内网IP>:9090" \
  -e GRPC_LISTEN=":9090" -e METRICS_LISTEN=":9091" \
  -e MASTER_ADDRS="<master1-host>:9090,<master2-host>:9090" \
  -e MAX_CONCURRENCY=16 -e WORK_DIR=/tmp/miniflow-worker \
  -p 9090:9090 -p 9091:9091 \
  miniflow:latest /app/worker
```

Master 侧 compose 需要把 gRPC 端口发布出来或放在同一容器网络（如把 worker 加入 compose 的默认网络，并使用服务名 `master1:9090`）。

### 3.3 数据持久化与备份

- 唯一需要备份的是 PostgreSQL 库 `miniflow`。示例：
  ```bash
  docker compose exec postgres pg_dump -U miniflow miniflow > backup-$(date +%F).sql
  # 恢复
  cat backup-2026-12-16.sql | docker compose exec -T postgres psql -U miniflow miniflow
  ```
- Redis 配置为无持久化（`--appendonly no --save ""`），因为其中全部是易失缓存；丢失后会自动重建（Worker 心跳下一次 beat 写回、Leader 广播下一次续期写回）。
- Grafana/Prometheus 数据卷 `grafanadata`/`promdata` 可选备份；Grafana 配置（数据源、大盘）已通过 provisioning 文件固化在仓库中，卷丢失后重启自动重建。

### 3.4 升级 / 回滚

- 镜像采用多阶段构建并内嵌迁移；`master1`（`RUN_MIGRATIONS=true`）启动时自动执行增量迁移（advisory lock 保护，多实例并发安全）。
- 升级：`git pull && docker compose up -d --build`（compose 会逐个重建；Master 短暂切换由 Standby 接管，Worker 滚动重启期间其上的任务被 Detector 漂移重试）。
- 数据库迁移目前只做向后兼容的"只增不改"变更；回滚镜像前请确认旧版本兼容新表结构。生产升级前先 `pg_dump`。

### 3.5 监控告警建议

预置 Grafana 大盘覆盖吞吐、延迟、队列、HA、Worker 健康。建议在 Prometheus/Alertmanager 中为以下条件加告警：
- `sum(scheduler_is_leader) != 1` 持续 1 分钟（无 Leader 或脑裂迹象，正常应恒为 1）；
- `scheduler_workers_alive == 0` 持续 2 分钟；
- `max by (worker_id)(worker_heartbeat_age_seconds) > 20`（心跳偏老）；
- `rate(scheduler_dispatch_total{result="rpc_failed"}[5m])` 升高；
- `histogram_quantile(0.99, sum(rate(scheduler_dispatch_step_seconds_bucket[5m])) by (le)) > 0.05` 持续 10 分钟；
- `scheduler_queue_depth` 持续接近 `QUEUE_CAPACITY` 或长期不下降。

---

## 4. Kubernetes 示例（参考，未在真实集群验证）

`deploy/k8s/miniflow.yaml` 提供最小参考清单：Namespace、Secret（PG_DSN/REDIS_ADDR 占位）、双副本 Master StatefulSet（headless service、Pod 名作为 `MASTER_ID`、`GRPC_ADVERTISE`/`HTTP_ADVERTISE` 用 `<pod>.<svc>:port`）、三副本 Worker StatefulSet（`WORKER_ID` = Pod 名）、Console Deployment + NodePort Service。

注意事项：
- 需要集群内可访问的 PostgreSQL 与 Redis（示例假设外部地址，填写 Secret 后使用）。
- 使用同一个镜像 `miniflow:latest`（需自行 build & push 到你的镜像仓库并替换 `image:`）。
- Prometheus/Grafana 未包含在示例中，可用 kube-prometheus-stack 抓取 master/worker Pod 的 8081/9091 端口。
- 示例仅用于演示部署拓扑，未在真实 K8s 集群上验证；生产使用请结合网络策略、Ingress、认证代理、PodDisruptionBudget、持久卷与镜像仓库做调整。

---

## 5. 裸机部署（systemd 示例）

```bash
make build              # bin/master bin/worker bin/console
sudo useradd --system --no-create-home miniflow
sudo mkdir -p /opt/miniflow /etc/miniflow && sudo cp bin/* /opt/miniflow/
sudo chown -R miniflow: /opt/miniflow
```

`/etc/miniflow/master.env`：

```ini
PG_DSN=postgres://miniflow:pass@127.0.0.1:5432/miniflow?sslmode=disable
REDIS_ADDR=127.0.0.1:6379
MASTER_ID=master1
GRPC_LISTEN=:9090
GRPC_ADVERTISE=10.0.0.11:9090
HTTP_LISTEN=:8081
HTTP_ADVERTISE=10.0.0.11:8081
RUN_MIGRATIONS=true
```

`/etc/systemd/system/miniflow-master.service`：

```ini
[Unit]
Description=MiniFlow Master
After=network-online.target postgresql.service redis.service
Wants=network-online.target

[Service]
User=miniflow
EnvironmentFile=/etc/miniflow/master.env
ExecStart=/opt/miniflow/master
Restart=always
RestartSec=2
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

Worker 同理（`/app/worker` → `/opt/miniflow/worker`，env 设 `WORKER_ID`、`WORKER_ADVERTISE_ADDR`、`MASTER_ADDRS`、`MAX_CONCURRENCY` 等），Console 设 `HTTP_LISTEN`、`MASTER_HTTP_ADDRS`。Master 需要运行两个实例（第二台机器 `MASTER_ID=master2`、`RUN_MIGRATIONS=false`，`ELECTION_LOCK_ID` 保持一致，PG/Redis 地址相同）。PostgreSQL 与 Redis 可使用系统包或容器，保证两个 Master 都能访问即可。

> 裸机部署时 PG 需开启 `max_connections` 足够（每 Master 约 10 连接 + 每 Worker 约 5 连接 + Console）。

---

## 6. 排障速查

| 现象 | 排查 |
| --- | --- |
| Console 触发返回 503 `no active master available` | 看两个 Master 日志：应恰好一个 `became active master`；检查二者能否连同一 PG、`ELECTION_LOCK_ID` 是否一致；`curl :8081/internal/leader` 看状态；Redis 不可用不影响选主，但会影响 Console 快速发现（会回退静态地址） |
| 两个 Master 都显示 `is_leader=true` | 正常不会发生；确认是否误配置了不同的 PG 库或 `ELECTION_LOCK_ID`；看 PG `SELECT * FROM leader_epoch;` 与告警 `sum(scheduler_is_leader)` |
| 旧主回归后仍 `is_leader=true` 但没有任务执行 | 查看是否 Fenced：日志出现 `fencing token rejected`；正常情况下会自动退位，如卡住重启该容器 |
| Worker 一直显示 DEAD 或在线数为 0 | `docker compose logs worker1` 看心跳报错；确认 `WORKER_ADVERTISE_ADDR` 是 Master 可达地址（容器内 `wget http://worker1:9091/healthz`）；确认 PG/Redis 连接与 `HEARTBEAT_INTERVAL < HEARTBEAT_TTL < WORKER_TIMEOUT` |
| 任务长时间 PENDING | 看 `GET /api/workers` 是否有 ALIVE 且 `active_tasks < max_concurrency` 的 Worker；看 Master `/metrics` 的 `scheduler_dispatch_total{result="no_worker"}` 与 `scheduler_queue_depth`；检查任务是否被禁用/实例是否已失败取消 |
| 任务反复 FAILED/TIMEOUT | 打开 Console 实例详情查看任务日志与 `retry_count`；任务级超时由 `timeout_seconds` 判定，与 Worker 心跳无关；Worker 日志有 `task finished ... status=TIMEOUT` |
| `docker compose up` 构建时拉镜像超时 | 配置 Docker registry mirror（`/etc/docker/daemon.json` 的 `registry-mirrors`）；`Dockerfile` 中 `GOPROXY` 默认 `https://goproxy.cn,direct`，海外服务器可改为 `https://proxy.golang.org,direct` 或留空 |
| 迁移失败 | 看 master1 日志中的 SQL 错误；确认 PG 用户对库有 DDL 权限；`RUN_MIGRATIONS` 只需一个 Master 开启 |
| Grafana 无数据 | 检查 Prometheus Targets（http://localhost:19090/targets）中 `miniflow-master`/`miniflow-worker` 是否 UP；`deploy/prometheus/prometheus.yml` 里的目标名与 compose 服务名一致；容器网络是否正常 |

### 6.1 健康检查端点

- Master：`GET http://<host>:8081/healthz`（进程存活）、`GET /readyz`（Active 200 / Standby 503）、`GET /metrics`；
- Worker：`GET http://<host>:9091/healthz`、`GET /metrics`；
- Console：`GET http://<host>:8080/api/healthz`；
- 集群级：`GET /api/overview`（Console）或 `GET /internal/leader`（Master）确认 `is_leader` 与 `fencing_token`。