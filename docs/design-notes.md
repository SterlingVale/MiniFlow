# MiniFlow 设计取舍与面试问答

本文档回答两类问题：**为什么这样设计（以及代价是什么）**，以及**面试/答辩中围绕 MiniFlow 的常见追问**。所有描述与源码一致；已知不足会如实列出，不夸大。

---

## 一、关键设计决策

### 1. 选主：PostgreSQL Advisory Lock + 独立单连接

**做法**：Elector 持有一个 `MaxConns=1` 的独立 pgxpool，在**同一条会话连接**上 `pg_try_advisory_lock(lockID)`；持锁期间每 2s 在该连接 `SELECT 1`；退位时 `pg_advisory_unlock` 后 `Hijack` 关闭底层连接。

**为什么不用 Redis 分布式锁**：Redis 锁要自己处理过期时间、续期、主从异步复制丢锁（failover 后可能双持有）、以及"锁租约到期但旧持有者不知道自己已失去锁"的问题，正确性很难保证。PG 会话级 advisory lock 绑定在连接上：**只要进程死了/连接断了，锁立即自动释放**，不需要租约续期逻辑，也不会出现"锁过期了但持有者还以为自己持有"的情况。选主频率很低（只在故障切换时发生），放在 PG 上不构成瓶颈。

**为什么必须独立连接**：业务连接池会回收、重建、并发复用连接，会话级锁可能被意外释放或在错误的连接上解锁；单连接池保证锁的生死与这条 TCP 连接完全一致。连接池禁用空闲回收（MaxConnLifetime/MaxConnIdleTime 设为 0）避免连接到期导致锁丢失。

**代价**：PG 是选主的单点（但 PG 本身就是真相源，PG 挂了系统本来就不能工作）；Standby 每 1s 轮询一次 `pg_try_advisory_lock`，开销可忽略。

### 2. Fencing Token：为什么"行级 `fencing_token <= $token`"不够，还要 `leader_epoch` 表

仅靠每行上的 `WHERE fencing_token <= $token` 只能拦住"新 Leader 已经写过的行"。场景：master1 被网络分区后仍自认为 Leader，此时 master2 当选并把 `leader_epoch.fencing_token` 推进到 2。master1 手里 token=1，去下发一个**新 Leader 从未碰过**的 PENDING 任务——这一行 `fencing_token = 0`，行级条件 `0 <= 1` 成立，写入就会成功，造成脑裂。

因此在原始 7 表之外**新增一张单行守卫表 `leader_epoch`**（`CHECK (id = 1)`）：

- 每个 Master 当选时在持锁连接上：`nextval('fencing_token_seq')` → `UPDATE leader_epoch SET fencing_token=$token, holder=$masterID`；
- 所有受保护写语句的 `WHERE` 都同时包含：
  - 行级：`fencing_token <= $token`（记录是谁最后一次合法写）
  - 全局：`EXISTS (SELECT 1 FROM leader_epoch e WHERE e.id=1 AND e.fencing_token <= $token)`
- 影响行数为 0 时用 `classifyTask` 区分 `OutcomeConflict`（状态不匹配）还是 `OutcomeFenced`（`leader_epoch.fencing_token > token` 或行上的 `fencing_token > token`）；得到 `OutcomeFenced` 后立即 `onFenced` → `elector.Revoke()` 退位。

**不变式**：Token 来自 sequence，单调递增永不回退；`leader_epoch.fencing_token` 只在当选时推进。所以任意时刻数据库只接受当前/更新 Leader 的写。旧 Leader 即使还活着、还在发 RPC 和写 SQL，它的所有写都影响 0 行，并且会被主动识别后自杀退位。

**测试验证**：`TestStoreFencingRejectsStaleLeader` —— epoch 从 5 推进到 10 后，旧 token 5 对所有状态（包括从未被新 Leader 触碰过的 PENDING 行）的写全部返回 `Fenced`，新 token 10 成功；端到端测试里杀主切主后旧实例的 `fencing_token` 小于新实例，且 Console 再触发成功。

**代价**：每条写 SQL 多一个 `EXISTS` 子查询（单行表，代价可忽略）；当选时多两次写。

### 3. PostgreSQL 唯一真相源；Redis 只做加速且可降级

Redis 中存的东西：Worker 心跳（`EX HEARTBEAT_TTL` 过期）、Worker 负载视图、Leader 广播、ExecutionID 幂等加速键 `SETNX`。

**每处使用都有 PG 兜底**：
- Worker 发现/负载均衡：优先读 Redis 心跳，Redis 错误或为空时回退 `store.ListWorkers`（PG 心跳表）；
- 心跳失败检测：Detector 取 PG `last_heartbeat` 与 Redis 心跳时间戳的**较新者**，Redis 丢了不影响 PG；
- Leader 发现：Redis 广播只用于 Console/Worker 快速找到 Active，失败时回退配置的静态地址列表与 `X-Leader-Addr` 提示；
- 幂等门：Redis 挂了 `idempotencyGate` 直接放行，由 PG 状态机 CAS + 唯一索引 + Worker 内存去重兜底。

**代价**：Redis 故障时调度器每次下发前都要读 PG 取 Worker 列表，延迟上升；心跳检测与触发路由退化为静态轮询。**正确性不受影响**。

### 4. 投递语义：at-least-once + 幂等结算（不宣称 exactly-once）

分布式环境下"任务执行"和"记录结果"之间没有原子事务：Worker 执行完但上报丢失、Master 判定超时但 Worker 实际已成功、切主瞬间同一任务被新 Leader 重新下发等，都可能导致同一 `execution_id` 被执行多次或结果重复上报。宣称 exactly-once 是伪命题，除非任务本身支持两阶段提交。

MiniFlow 的承诺是 **at-least-once 投递 + 效果幂等**：

1. **ExecutionID 唯一**：每个节点执行记录在触发时生成一个 UUID；同一次执行记录的重试复用同一个 `execution_id` 并递增 `retry_count`，`task_execution.execution_id` 上有唯一索引。
2. **Master 状态机 CAS**：`PENDING→DISPATCHED` 只有一个写者能成功；终态结算 `WHERE status = ANY(from)` 保证重复上报不会把 `SUCCESS` 改成 `FAILED`，也不会重复触发子节点入队/实例收尾（`ListReadyChildren` 失败后再次结算时子节点可能已入队，但队列去重保证每个 ExecutionID 在队列中只有一份）。
3. **Worker 两层去重**：
   - 内存：同一 ExecutionID 正在执行 → 返回 `duplicate`；已完成且未超过 `FinishedTTL`（10 分钟）→ 返回 `duplicate` 并**补发一次终态结果**（覆盖"上次上报丢了"的情况），而不是重新执行；
   - 跨重启：`idempotencyGate` 用 Redis `SETNX` 抢占，发现键已存在时查 PG：任务已 `SUCCESS` → 直接补发成功上报；任务 `DISPATCHED/RUNNING` → 判定重复下发并拒绝（`duplicate=true`），由正在执行/原执行者负责上报；其它状态（说明是上次执行中途崩溃/被重置）→ 删键重新抢占。
4. **失败重试预算的并发安全**：`RetryResetToPending` 在一条 SQL 里判定 `retry_count < retry_limit` 并 `retry_count+1, status='PENDING'`；并发 12 个上报同时申请重试只有 1 个生效（`TestStoreRetryBudgetConcurrent`）。重试复用同一 `execution_id` 和同一行任务记录，`retry_count` 递增。

**边界（如实说明）**：任务的外部副作用（比如往第三方接口发请求）如果被重复执行，需要业务方用 `execution_id`（或 `execution_id + retry_count`）做幂等键。另外"Worker 已完成并上报 SUCCESS 但上报在网络上丢了，且 Master 超时判了 TIMEOUT"的竞态下，Worker 本地 `FinishedTTL` 内收到重复下发会补报旧结果，Master 若已判 TIMEOUT 且重试预算耗尽则实例已 FAILED，补报会被 `terminal=true` 拒绝——这是可观测的一致结果（需要人工核对日志），不会重复执行两次。

### 5. 为什么心跳超时与任务超时严格分离

- Worker 心跳回答的是"**这个进程还活着吗**"。Worker 可能因为任务多、GC、短暂网络抖动导致心跳晚了，但它上面跑的长任务完全正常。
- 任务超时回答的是"**这个任务允许跑多久**"。这是任务自身的 SLA 属性（`timeout_seconds`，节点可覆盖）。

如果混在一起（比如"心跳丢两次就杀任务"），一个合法的 2 小时批处理会被 30 秒心跳阈值误杀；反之如果只靠任务超时，Worker 宕机后该 Worker 上的任务要等到 `timeout_seconds`（可能几小时）才能恢复。

**实现**：Detector 两条独立 SQL/逻辑：
- 心跳超时 → `MarkWorkerDead`（只改 Worker 状态）+ 漂移该 Worker 上的活跃任务（`ListOrphanActiveTasks`：任务 `DISPATCHED/RUNNING` 但 Worker 已非 ALIVE/不存在）；
- 任务超时 → `ListTimedOutTasks`：`COALESCE(started_at, dispatched_at, updated_at) + timeout_seconds < NOW()`（`DISPATCHED` 阶段也要超时兜底，因为 Worker 可能收到后没上报 RUNNING 就挂了/RPC 丢了）。
任务因自身超时被判 `TIMEOUT` 并重试时，不依赖 Worker 是否存活，但仍会向已知 `worker_id` 发 Cancel 让它杀掉可能还在跑的子进程组。

### 6. 为什么用 Setpgid + 杀进程组

任务命令是 `/bin/sh -c "..."` 这类 shell 命令时，shell 会再 fork 孙子进程（例如 `sleep 100`）。只 `Kill` 直接子进程（shell）会留下孙子进程继续跑、占资源、甚至持有管道导致日志读取不返回。Go 子进程设置 `SysProcAttr{Setpgid: true}` 后子进程成为新进程组 leader，超时/取消时 `syscall.Kill(-pgid, SIGKILL)` 将整组原子击杀。单元测试 `TestRunnerTimeoutKillsProcessGroup`（unix build tag）用 shell 启动一个后台 `sleep` 并写 PID 文件，验证超时后孙子进程确实死亡。

**为什么用 SIGKILL 而不是 SIGTERM**：任务超时/实例失败时需要确定性立刻终止，不给不可信任务拖延/忽略信号的机会；如需优雅停止应由任务自己处理，调度平台保证"上限时间+确定性回收"。

### 7. 下发顺序：先 CAS 写 DB `DISPATCHED`，再 gRPC Dispatch

- 如果先发 RPC 再写 DB：Worker 可能已经把任务跑完并上报，Master 处理上报时还是 PENDING 或还没写入 DISPATCHED，状态机乱套；或 Master 在发 RPC 后、写 DB 前崩溃 → 任务在 Worker 上跑而 DB 是 PENDING，新 Master 会重复下发。
- 先写后发：中间崩溃留下 `DISPATCHED` 记录，新 Master 的 Detector 会按任务超时兜底（`dispatched_at + timeout_seconds`），且 Worker 的 `idempotencyGate` 能通过 PG 记录识别重复。

**如果 gRPC 失败/Worker 拒绝（`at_capacity` 等）或超时**：`DISPATCHED→PENDING` 回滚 + `retry_count+1` 重新入队（`handleDispatchFailure`）。这里有一个**有意的取舍**：基础设施层面的下发失败也会消耗一次重试预算，`retry_limit=0` 的任务遇到一次 RPC 失败就会直接 `FAILED`；若回滚 SQL 本身失败（比如 Master 刚好被 Fenced），任务保持 `DISPATCHED`，由 Detector 超时兜底。更精细的做法是把"调度尝试"和"执行失败重试"分开计数（见"可改进点"），当前实现选择简单且所有状态都有兜底。

### 8. 内存队列可丢弃、可从 PG 重建

Master 的内存队列只是加速结构，不持久化（`chan` + 去重 map + 容量背压）。持久的"待执行集合"是 PG 中状态为 `PENDING` 的任务。新 Leader 当选后的 Recovery（立即执行 + 每 10s 对账）会：
- 把 `FAILED/TIMEOUT` 且 `retry_count < retry_limit` 的任务（上次重试流转中断的）重置为 `PENDING` 并入队；
- 用 SQL 从 `dag_edge + task_execution` 即时推导入度，找出"RUNNING 实例中 PENDING 且所有父节点均 SUCCESS"的任务全部入队，恢复内存队列；
- 收尾"所有任务都 SUCCESS 但实例仍 RUNNING"的实例；对"RUNNING 实例中存在重试耗尽的 FAILED/TIMEOUT 任务"补做实例失败级联取消。

**为什么 Recovery 不碰 `DISPATCHED/RUNNING`**：那些任务可能仍在某个 Worker 上执行，重置会造成并发重复执行；统一交给 Detector 按各自 `timeout_seconds` 兜底更安全。代价：如果旧 Leader 在 `PENDING→DISPATCHED` 写完后立刻崩溃且实际没有发 RPC，该任务要等一个 `timeout_seconds` 才被恢复——这是安全换取恢复速度的取舍。`DISABLE_INITIAL_RECOVER` 可在压测时关闭启动恢复。

### 9. 为什么不持久化入度

入度是 `dag_edge` 与 `task_execution` 的派生值。存一份 `indegree` 列意味着每次任务成功都要额外维护它，还要处理 CAS 失败/重复上报时的一致性。MiniFlow 在运行时用 SQL 推导：某节点就绪 = 它 `PENDING` 且 `NOT EXISTS (SELECT 1 FROM dag_edge e JOIN task_execution t ON t.instance_id=e.instance_id AND t.node_name=e.from_node WHERE e.instance_id=$1 AND e.to_node=$2 AND t.status <> 'SUCCESS')`。实例规模（每个实例几十到几百任务）下代价可接受，且不会出现"入度计数漂移"。

### 10. Worker 选择与负载均衡

- 每个 Master 内维护 `inflight[execution_id]` 和 `inflightCounts[worker_id]`（已选中但尚未被 Worker 上报终态的任务数），避免并发下发协程只看数据库存量导致超卖。
- 候选 Worker 的负载 = `Active + inflight`，负载率 = `负载 / MaxConcurrency`；`pickLeastLoadedWorker` 用容器堆按负载率升序（用交叉相乘比较 `a.Active*b.Max < b.Active*a.Max` 避免浮点误差），并列按 `Active`、再按 `WorkerID` 字典序保证确定性。过滤掉 `Addr` 空、`MaxConcurrency<=0`、已满载（`Active >= MaxConcurrency`）的 Worker。
- 没有任何可用 Worker 时任务留在 `PENDING`，不写 DB，等待容量释放信号 `wakeCh`（`clearInflight` 释放名额时 `wakeDispatch()` 非阻塞通知）或短退避 `NO_WORKER_BACKOFF`（默认 25ms）后重新入队。
- `at_capacity` 是兜底：由于网络延迟和 inflight 记账误差，Worker 仍可能真实拒绝，回滚重试即可。

### 11. 实例失败级联取消

任务重试预算耗尽 → `onTerminalFailure` → `store.FailInstance`：在一个事务里 `FOR UPDATE` 锁住该实例所有 `PENDING/DISPATCHED/RUNNING` 任务，CAS 为 `CANCELLED`（`UPDATE ... WHERE status IN (...)`），把实例置 `FAILED`，返回被取消的任务列表；Scheduler 对其中原本 `DISPATCHED/RUNNING` 且有 `worker_id` 的任务异步发 `Cancel` RPC（gRPC 超时 2s，尽力而为）。Worker 收到 Cancel 杀进程组；即使 Cancel 丢失，Detector 的孤儿/超时扫描也会通过任务 CAS 发现"已被取消"，不会再推进。`PENDING` 任务可能仍在内存队列中，出队下发时 `MarkDispatched` 因状态已是 `CANCELLED` 返回 `Conflict`，被直接丢弃。

### 12. 触发路由与 Cron

- **手动触发必须经过 Active Master**：创建实例是受 Fencing 保护的 Master 写路径，Standby 不能写。Console 的候选地址顺序：Redis Leader 广播 → `MASTER_HTTP_ADDRS` → Standby 返回的 `X-Leader-Addr`；连接错误/503 自动换下一个并重试一轮。这样切主瞬间 Console 也能在 1 秒内路由到新 Leader，无需重启。
- **Cron 只在 Active Master 上跑**：`robfig/cron/v3` + 标准 5 段解析，每 `CRON_RELOAD_INTERVAL` 热重建调度表（检测任务增删改/启停）；每个触发调用同一个 `TriggerJob(ctx, jobID, "CRON")`。主备切换后新 Leader 在 15s 内重新加载，期间错过的触发不会补跑（轻量调度器的取舍；如需补偿可记录上次触发时间做追赶）。
- Cron 触发与手动触发并发时，同一任务可以同时有多个实例——实例之间互不影响。

### 13. 调度吞吐优化：`wakeCh` 唤醒 + 短退避

压测初期发现任务吞吐只有 ~46 tasks/s：没有可用 Worker 容量时，每个 dispatch 协程固定 `time.Until(NoWorkerBackoff=200ms)` 睡眠，且成功释放 inflight 时不会唤醒等待者。优化：

- 调度器增加 `wakeCh chan struct{}`（容量 1）；`clearInflight` 释放成功任务时调用 `wakeDispatch()`；
- 无 Worker 可用时 `waitForCapacity(ctx)` 同时等待 `wakeCh`、短退避定时器（默认 25ms）与 ctx；
- 下发 RPC 失败回滚后的重试退避默认 50ms。
- 同机实测单 Worker `MAX_CONCURRENCY=4` 时吞吐 46 → 147.8 tasks/s；`MAX_CONCURRENCY=64` 时最近复测约 189 tasks/s（1000 任务突发），受 2 vCPU 上进程创建速率限制（详见 benchmark.md）。

### 14. 指标口径：`dispatch_step_seconds` 与 `dispatch_latency_seconds`

- `scheduler_dispatch_latency_seconds`：任务从进入队列（`QueuedAt`）到 RPC 返回完成——包含排队等待，突发打满 Worker 时必然很大，用于看端到端排队体验；
- `scheduler_dispatch_step_seconds`：`dispatchOne` 从开始"选 Worker + CAS + 发 gRPC"到 RPC 返回的净耗时——**调度延迟目标 P99 < 50ms 用这个指标评判**，因为它衡量调度器自身的处理延迟，与 Worker 执行容量无关。

两者都在 Prometheus 中暴露，Grafana 大盘与 `cmd/bench` 同时统计。

---

## 二、面试 / 答辩问答

**Q1：两个 Master 同时认为自己是 Leader 怎么办？**
不会同时（长期）认为。选主基于 PG 会话级 advisory lock，同一时刻只有一个会话能持有同一把锁；旧 Leader 只有在连接断开或锁被释放后才失去锁，而连接断开后它的租约上下文也会被取消。即使旧 Leader 因为 GC 停顿/网络分区短暂"自认为活跃"，它的所有写都带 Fencing Token 且被 `leader_epoch` 行守卫拒绝（`OutcomeFenced`），收到 Fenced 后它会主动退位。它是"逻辑上被隔离"，无法对系统状态产生任何影响。

**Q2：旧 Leader 被分区后恢复，会发生什么？**
分区期间它向 PG 的写全部超时/失败，Detector/调度/上报处理拿不到结果或拿到 Fenced，触发 `Revoke` 退位并关闭节点会话。回归后它重新参与选主，此时是 Standby（新 Leader 仍持锁），只做只读/心跳检测类工作；直到新 Leader 挂掉才可能再次当选，并拿到新的更大的 Token。

**Q3：Master 在"CAS 成 DISPATCHED"和"发 Dispatch RPC"之间宕机，任务会怎样？**
任务停留在 `DISPATCHED` 且没有 Worker 上报。新 Leader 的 Detector 在 `dispatched_at + timeout_seconds` 后判定任务超时，走 `TIMEOUT` 失败/重试流程；因为 Worker 实际上没收到，不存在重复执行。如果 Worker 其实收到了，它会执行并按幂等上报，若超过超时则被 Cancel 杀掉。

**Q4：Master 在收到 Worker"SUCCESS"上报后、更新子节点前宕机？**
`HandleReport` 先 `MarkTerminal(SUCCESS)` CAS 落库，然后才推进入度（`ListReadyChildren` SQL 即时推导）。如果写成功但推进子节点前宕机：新 Leader 的 Recovery 会扫描"父节点全部 SUCCESS 的 PENDING 任务"并重新入队，不会丢；如果实例收尾没做，Recovery 的 `FinalizeAllSuccessInstances` 会收尾。如果在写成功之前就宕机，Worker 没收到 ack 会持续重试上报直到 `accepted/terminal/retryable=false`，新 Leader 会重新结算。

**Q5：Worker 执行完任务并上报 SUCCESS，但网络丢了，Master 超时判 TIMEOUT；此时任务被重新下发到另一个 Worker，会执行两次吗？**
可能执行第二次（这是 at-least-once 的代价）。但若旧 Worker 还活着并再次收到同一 ExecutionID 的下发，它本地的 `FinishedTTL` 去重会返回 `duplicate` 并补发上次的 SUCCESS 结果，而不是重新执行。若旧 Worker 已宕机，任务确实会在新 Worker 上重新执行——这保证任务最终完成。业务若不能容忍重复，需要用 `execution_id` 做幂等。**MiniFlow 不承诺 exactly-once。**

**Q6：Worker 挂掉后，它上面跑的任务多久能恢复？**
下一次 Detector 扫描（默认 5s）时：心跳超过 `WORKER_TIMEOUT`（默认 30s）→ Worker 标 `DEAD` → 该 Worker 上 `DISPATCHED/RUNNING` 任务漂移为 FAILED 并走重试（若预算允许重新入队，由其它 Worker 接手）。所以最坏约 `WORKER_TIMEOUT + DETECTOR_INTERVAL`（默认 ~35s），而不必等任务的 `timeout_seconds`（可能几小时）。Worker 优雅退出时会主动 `MarkWorkerOffline`，下一次扫描立刻漂移（秒级）。

**Q7：任务级超时和心跳超时分别对应什么？举一个例子说明为什么要分开。**
心跳超时 = "Worker 进程是否还活着"，用于故障探测和任务漂移；任务超时 = "这个任务允许执行多久"，由任务自身 `timeout_seconds` 决定并可被节点覆盖。例如一个 2 小时的 ETL 节点跑在健康 Worker 上，心跳正常；若平台错误地用"心跳超时就杀任务"的策略，它会被误杀。反过来一个 `sleep` 死循环任务，Worker 健康心跳正常，只能靠任务级超时来终止。

**Q8：为什么不用 Redis 锁选主？**
Redis 锁的租约与 failover 异步复制可能导致双持有（主从切换时旧主上的锁未同步到新主）；而且"锁过期但持有者不知道"的经典问题需要 fencing 或额外机制解决。PG advisory lock 绑定会话，连接断开自动释放，天然避免租约悬挂；PG 本身又是真相源，少一个基础设施依赖。选主不是高频操作，PG 完全够用。

**Q9：Fencing Token 的行级条件为什么不足？你们怎么解决的？**
行级 `WHERE fencing_token <= $token` 只能拦住"新 Leader 已经写过的行"；旧 Leader 写一个从未被新 Leader 触碰的 PENDING 行（`fencing_token=0`）不会被拦。解决办法是加 `leader_epoch` 单行守卫表：当选时把全局 epoch 推进到新 Token，所有写都带 `EXISTS (SELECT 1 FROM leader_epoch WHERE id=1 AND fencing_token <= $token)`，旧 Token 的任何写都会影响 0 行并被识别为 `OutcomeFenced` 触发退位。

**Q10：任务状态机如何保证并发安全？重试预算会不会被并发上报超扣？**
所有迁移都是单条 SQL CAS：`UPDATE ... WHERE execution_id=$1 AND status = ANY($expected) AND fencing 守卫`。重试重置 `RetryResetToPending` 的 `WHERE` 同时要求 `retry_count < retry_limit`，并在同一语句里 `retry_count = retry_count + 1, status='PENDING'`，数据库行锁保证并发只有一个生效。集成测试 `TestStoreRetryBudgetConcurrent`（12 并发只 1 次成功）和 `TestStoreCASConcurrentTerminalTransition`（24 并发只有一个终态迁移生效）验证了这一点。

**Q11：同一个任务被重复上报 FAILED，会扣两次重试预算吗？**
不会。第一次上报 CAS 成 FAILED → `RetryResetToPending(from=[FAILED])` 成功，任务变 PENDING 且 `retry_count+1`。重复上报到达时任务已是 PENDING（不是 FAILED），`MarkTerminal(from=[DISPATCHED,RUNNING])` 返回 Conflict，`classifyTask` 返回当前状态 PENDING，处理器识别为"已被重置等待重试"并返回 `accepted=false, retryable=false` 让 Worker 停止；不会再次触发重试重置。如果第一次在重置前崩溃，这次上报会补做重置——恰好一次的效果。

**Q12：为什么任务日志只保留尾部 64KB？**
防止一个疯狂 `while true; do echo ...; done` 的任务把 Worker 内存和 `task_log` 打爆。日志缓冲是有界 ring buffer（`logbuf.go`），超限丢弃头部、保留最新尾部；随终态上报一次性写入 `task_log`。完整日志应该由业务任务自己写对象存储/日志系统，调度平台只保存诊断需要的尾部。

**Q13：Redis 挂了会怎样？**
心跳：Worker 仍写 PG 心跳，Detector 取 PG/Redis 较新时间戳，照常检测；负载均衡：Master 读 Redis 心跳失败后回退 `ListWorkers`（PG）；触发路由：Redis Leader 广播不可用，Console 回退静态 `MASTER_HTTP_ADDRS` 列表 + `X-Leader-Addr`；幂等门：SETNX 失败直接放行，由 PG 状态机 CAS + Worker 内存去重兜底。系统降级（延迟上升、去重变弱），但正确性不丢。

**Q14：Console 如何知道谁是 Active Master？主备切换瞬间用户点"触发"会怎样？**
Console 顺序尝试：Redis 广播的 Leader HTTP 地址 → 配置的 `MASTER_HTTP_ADDRS` 列表 → 响应头 `X-Leader-Addr` 提示；连接失败或收到 503 就换下一个并重试一轮。Standby 的 `/internal/trigger` 明确返回 503 且尽量带上 Active 的地址。切换窗口（旧 Leader 已退位、新 Leader 尚未当选，通常 1~2 秒）内触发请求会收到 503 `no active master available`，用户重试即可；不会有任何实例被创建两次或丢失。

**Q15：Cron 会不会被两个 Master 重复触发？**
Cron 调度器只在 Active Master 任期内运行；新 Leader 当选后才创建 `cronLoop`，旧 Leader 退位时其任期 ctx 被取消、cron 停止。选主是互斥的，所以正常不会重复。极端边界：旧 Leader 在失去锁的瞬间正好触发了一个 cron，该 `TriggerJob` 带旧 Token，`CreateInstance` 被 `leader_epoch` 守卫拒绝并 Fenced，不会写入重复实例。

**Q16：为什么用 Kahn 算法做环检测？拓扑序有什么用？**
Kahn：统计入度、BFS 依次移除入度为 0 的节点，输出节点数 < 总节点数 ⇔ 存在环；复杂度 O(V+E)。同时得到的拓扑序用于触发时按依赖顺序插入节点快照、确定性输出（测试可预期），并能在报错时给出环上的节点名方便前端提示。所有节点执行记录在触发时就已创建，运行期无需等待拓扑序。

**Q17：压测数据怎么样？瓶颈在哪？**
见 [benchmark.md](benchmark.md)。2 vCPU 测试机上（单 Master + 单 Worker，`MAX_CONCURRENCY=64`）：轻载（8 个单节点实例）时调度步骤 P99 为 48.0ms（达标 <50ms）；100 节点单实例与 1000 任务突发时 step P99 分别为 95.5~96.4ms / 98.8ms（超出目标，单步 p50 也升至 35~40ms），端到端吞吐约 189 tasks/s，1000/1000 成功，瓶颈是 2 vCPU 上大量 `/bin/true` 子进程创建打满 CPU 及其与 Master/PG/Redis 的 CPU 争用，不是调度管道逻辑。**我们不在本机宣称"单 Master 1000 tasks/s"或全场景 P99<50ms 的实测数字**；压测工具与方法已固化，可在多核服务器上复现验证。理论上的优化方向：批量 CAS/批量 Dispatch、减少每任务 SQL 往返、PG 提交优化、多 Master 分片、多 Worker 横向扩容执行侧。

**Q18：如果要支持"取消某个正在运行的实例"或"任务 DAG 支持分支/条件"如何扩展？**
取消实例：复用 `FailInstance` 的级联取消逻辑，增加 API `POST /api/instances/{id}/cancel`（将实例置 `CANCELLED` 状态并取消活跃任务，对 Worker 发 Cancel）。条件分支：DAG 节点增加 `when` 表达式由 Master 在父节点完成后评估，跳过的节点置 SKIPPED 并继续推进子节点；当前实现只支持"全部父节点成功才执行、任一父节点最终失败则实例失败"的语义。

**Q19：这个项目还有哪些不足 / 可以继续改进的点？**
- **单 Master 写放大**：每个任务下发 1 次 CAS UPDATE + 1 次 gRPC + 1 次上报 CAS/收尾 SQL；单 Master 纵向扩展有上限，可做批量结算/批量 CAS、按任务分片多 Master。1000 tasks/s 目标未在真实多核服务器上验证。
- **下发失败消耗重试预算**：基础设施层面的 RPC 失败与任务真实失败共用 `retry_count`，`retry_limit=0` 时一次 at_capacity 就直接 FAILED；可拆成 `dispatch_attempts` 与 `retry_count` 两列。
- **调度恢复窗口**：切主后 `DISPATCHED` 任务要等自身超时才会被重置。
- **Cron 无补偿**：切主期间（≤15s 重新加载窗口）错过的触发不补跑。
- **Worker 隔离有限**：仅进程组 + SIGKILL，无 cgroup/容器级 CPU/内存限制；可用容器运行时替换 runner。
- **Console 无鉴权**：面向内网/演示场景，公网部署需要加认证（OAuth/JWT/Basic）+ HTTPS 反向代理。
- **日志与审计**：只保留任务日志尾部 64KB，没有独立的审计日志/操作记录。
- **指标**：`worker_heartbeat_age_seconds` 在 Redis 降级时只能反映 PG 心跳；Grafana 大盘未在本仓库 CI 中做渲染测试。

---

## 三、故障场景速查表

| 故障 | 检测机制 | 恢复动作 | 不变量 |
| --- | --- | --- | --- |
| Worker 崩溃/失联 | Detector 心跳超时（PG/Redis 取较新，`WORKER_TIMEOUT`） | 标 DEAD → 漂移孤儿任务 → 重试或实例失败 | 已上报终态不重复；≥1 次执行保证完成 |
| Worker 收到 Dispatch 后没上报 RUNNING | Detector 任务超时（`DISPATCHED` 起算 `dispatched_at`） | 判 TIMEOUT → 重试/失败，Cancel 该 Worker | 不依赖心跳，按任务 SLA |
| 任务超时/失控 | Worker 进程组定时 `SIGKILL`；Master Detector 任务超时兜底 | 任务 TIMEOUT → 重试或实例失败 | 孙子进程一并清理 |
| Worker 心跳偶尔延迟但任务正常 | 心跳与任务超时分离；任务只按自身 `timeout_seconds` | 不中断任务 | 长任务不被误杀 |
| Master 宕机（Active） | PG 会话断开 → advisory lock 自动释放；Standby 1s 重试选主 | 新 Leader 取新 Token 推进 `leader_epoch` → Recovery 重建队列/收尾 | 旧 Token 写被 Fenced；消息按 at-least-once 收敛 |
| Master 被网络分区但未死 | 写路径 `OutcomeFenced` → `onFenced` → 退位 | 旧 Leader 停任期 ctx、释放锁连接 | 不会脑裂双写 |
| Master 在 CAS 与 RPC 之间崩溃 | 新 Leader Recovery 不碰 `DISPATCHED`；Detector 任务超时兜底 | 超时后重置/失败 | 任务不会永久卡死 |
| 上报丢失/重复 | Worker Reporter 重试；Master CAS 幂等 + Worker 补报 | 终态只生效一次；子节点入队去重 | 重复上报无副作用 |
| 实例中某任务重试耗尽 | `onTerminalFailure` | 实例 FAILED，其余活跃任务 CANCELLED + 通知 Worker 杀进程组 | 不再调度被取消任务（CAS 冲突丢弃） |
| Redis 全部丢失 | 各处捕获错误降级 | 心跳读 PG、Leader 走静态地址 | 正确性不依赖 Redis |
| PostgreSQL 宕机 | 所有组件报错/重试；advisory lock 会话断开 | PG 恢复后 Master 重新选主，Worker 重试上报/心跳 | PG 恢复即恢复；期间不产生新实例 |