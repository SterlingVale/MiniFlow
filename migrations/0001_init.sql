-- MiniFlow 初始 Schema (0001)
--
-- 设计原则：PostgreSQL 是唯一状态真相源。
--   * Redis 只保存心跳/负载缓存/Leader 发现信息，丢失不影响正确性；
--   * 入度不持久化，运行时从 dag_edge + task_execution 状态推导；
--   * 所有 Master 写路径 SET fencing_token = $token 且带
--     WHERE fencing_token <= $token 条件（见 0002 的 leader_epoch 守卫）。

-- Fencing Token 来源：PG sequence（单调递增，永不回退）
CREATE SEQUENCE IF NOT EXISTS fencing_token_seq;

-- 1. 任务定义
CREATE TABLE IF NOT EXISTS job_def (
    id              BIGSERIAL PRIMARY KEY,
    name            VARCHAR(128) NOT NULL,
    cron_expr       VARCHAR(64),
    dag_json        JSONB NOT NULL,
    retry_limit     INT NOT NULL DEFAULT 0,
    timeout_seconds INT NOT NULL DEFAULT 300,
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. 任务实例（一次触发 = 一个实例）
CREATE TABLE IF NOT EXISTS job_instance (
    id              BIGSERIAL PRIMARY KEY,
    job_id          BIGINT NOT NULL REFERENCES job_def(id),
    trigger_type    VARCHAR(32) NOT NULL,           -- CRON / MANUAL / API / BENCH
    status          VARCHAR(32) NOT NULL,           -- RUNNING / SUCCESS / FAILED
    fencing_token   BIGINT NOT NULL DEFAULT 0,
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_instance_status ON job_instance(status);
CREATE INDEX IF NOT EXISTS idx_instance_job ON job_instance(job_id, id DESC);

-- 3. DAG 边（持久化依赖关系，重启可重算入度）
CREATE TABLE IF NOT EXISTS dag_edge (
    id              BIGSERIAL PRIMARY KEY,
    instance_id     BIGINT NOT NULL REFERENCES job_instance(id),
    from_node       VARCHAR(64) NOT NULL,
    to_node         VARCHAR(64) NOT NULL,
    UNIQUE(instance_id, from_node, to_node)
);
CREATE INDEX IF NOT EXISTS idx_edge_instance ON dag_edge(instance_id);

-- 4. 节点执行记录（核心表）
CREATE TABLE IF NOT EXISTS task_execution (
    id              BIGSERIAL PRIMARY KEY,
    instance_id     BIGINT NOT NULL REFERENCES job_instance(id),
    node_name       VARCHAR(64) NOT NULL,
    execution_id    UUID UNIQUE NOT NULL,           -- 全局唯一，幂等键
    worker_id       VARCHAR(64),                    -- 稳定 ID，不用 IP
    status          VARCHAR(32) NOT NULL,           -- PENDING/DISPATCHED/RUNNING/SUCCESS/FAILED/TIMEOUT/CANCELLED
    retry_count     INT NOT NULL DEFAULT 0,
    fencing_token   BIGINT NOT NULL DEFAULT 0,
    version         INT NOT NULL DEFAULT 0,         -- 乐观锁版本号
    timeout_seconds INT NOT NULL DEFAULT 300,
    -- 以下为相对方案追加的列（只增不改，见 docs/architecture.md）
    retry_limit     INT NOT NULL DEFAULT 0,         -- 触发时从 job_def 快照，重试判定不需要 JOIN
    command         TEXT NOT NULL DEFAULT '',       -- 节点命令快照（job_def 被修改不影响运行中的实例）
    args            JSONB NOT NULL DEFAULT '[]'::jsonb,
    dispatched_at   TIMESTAMPTZ,                    -- 下发时间，用于 DISPATCHED 卡死检测
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(instance_id, node_name)
);
CREATE INDEX IF NOT EXISTS idx_task_status ON task_execution(status);
CREATE INDEX IF NOT EXISTS idx_task_worker ON task_execution(worker_id);
CREATE INDEX IF NOT EXISTS idx_task_instance ON task_execution(instance_id);
CREATE INDEX IF NOT EXISTS idx_task_active ON task_execution(status) WHERE status IN ('DISPATCHED', 'RUNNING');

-- 5. Worker 注册表（心跳同时写 Redis 加速 + PG 兜底）
CREATE TABLE IF NOT EXISTS worker_registry (
    worker_id       VARCHAR(64) PRIMARY KEY,
    host            VARCHAR(128),
    last_heartbeat  TIMESTAMPTZ,
    active_tasks    INT NOT NULL DEFAULT 0,
    max_concurrency INT NOT NULL DEFAULT 10,
    status          VARCHAR(32) NOT NULL DEFAULT 'ALIVE',   -- ALIVE / DEAD
    -- 追加列
    addr            VARCHAR(128),                           -- Worker gRPC 地址 host:port
    fencing_token   BIGINT NOT NULL DEFAULT 0,              -- Master 标记 DEAD 时同样走 fencing 校验
    registered_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 6. 任务日志（Master 收到 Worker 上报后落库）
CREATE TABLE IF NOT EXISTS task_log (
    id              BIGSERIAL PRIMARY KEY,
    execution_id    UUID NOT NULL,
    content         TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_task_log_exec ON task_log(execution_id, id);

-- 7. Fencing 守卫行（追加表）
-- 为什么需要它：行级条件 fencing_token <= $token 只能挡住“新 Master 已经写过的行”；
-- 老 Master 被分区后，若它去写一行新 Master 从未碰过的 PENDING 任务，行级条件无法拒绝。
-- 新 Master 当选后第一件事就是把 leader_epoch.fencing_token 推进到自己的 Token；
-- 所有写路径额外带 EXISTS (SELECT 1 FROM leader_epoch WHERE id=1 AND fencing_token <= $token)，
-- 这样老 Master 的任何写（包括从未被新 Master 触碰过的行）都会被 0 行影响拒绝。
CREATE TABLE IF NOT EXISTS leader_epoch (
    id              INT PRIMARY KEY CHECK (id = 1),
    fencing_token   BIGINT NOT NULL DEFAULT 0,
    holder          VARCHAR(128),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO leader_epoch (id, fencing_token, holder) VALUES (1, 0, '')
ON CONFLICT (id) DO NOTHING;