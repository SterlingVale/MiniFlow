// Package election 实现 Master 选主：PostgreSQL 会话级 advisory lock + Fencing Token。
//
// 为什么不用 Redis 锁：
//   - Redis 主从异步复制，Active 拿到锁后主节点宕机，锁可能丢失，Standby 抢到锁 → 双主脑裂；
//   - PG advisory lock 是会话级锁，绑定在具体连接上：连接断开自动释放，天然防锁泄漏；
//   - PG 本身是状态真相源，选主与状态写入在同一数据库内，语义一致。
//
// 实现要点：
//   - 选主必须使用独立连接池（MaxConns=1）持有锁连接，不能复用业务连接池；
//   - 抢锁成功后 SELECT nextval('fencing_token_seq') 得到单调递增的 Fencing Token，
//     并用同一条连接把 leader_epoch 推进到该 Token（Fencing 守卫，见迁移 0001 注释）；
//   - Active 期间定时 SELECT 1 保活；连接断开 → 锁自动释放 → 立即退出 Active；
//   - Standby 每 retryInterval（默认 1s）尝试 pg_try_advisory_lock，抢到即接管。
package election

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultLockID 是 MiniFlow 选主使用的 advisory lock ID：0x4D696E69 ("Mini")。
const DefaultLockID int64 = 0x4D696E69

// Callbacks 是选主状态变化的回调。
type Callbacks struct {
	// OnElected 在抢锁成功并获得 Token 后被调用（不得阻塞）。ctx 是本任期（term）的上下文，
	// 退出 Active 时会被 cancel；调用方应使用它启动调度/检测等任期 goroutine。
	OnElected func(ctx context.Context, token int64)
	// OnRevoked 在退出 Active 后被调用；必须阻塞等待本任期所有 goroutine 退出后才返回，
	// 保证同一 Master 进程内不会出现新旧两个任期并发调度。
	OnRevoked func()
}

// Elector 是单机选主器。
type Elector struct {
	dsn               string
	masterID          string
	lockID            int64
	retryInterval     time.Duration
	keepaliveInterval time.Duration
	keepaliveTimeout  time.Duration
	log               *slog.Logger

	// OnChange 在成为 Leader / 退出 Leader 时回调（用于更新指标）。
	OnChange func(isLeader bool, token int64)

	isLeader atomic.Bool
	token    atomic.Int64
	leasePID atomic.Int64
	revokeCh chan string
}

// New 创建 Elector。
func New(dsn, masterID string, retryInterval, keepaliveInterval time.Duration, log *slog.Logger) *Elector {
	if retryInterval <= 0 {
		retryInterval = time.Second
	}
	if keepaliveInterval <= 0 {
		keepaliveInterval = 2 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	return &Elector{
		dsn:               dsn,
		masterID:          masterID,
		lockID:            DefaultLockID,
		retryInterval:     retryInterval,
		keepaliveInterval: keepaliveInterval,
		keepaliveTimeout:  3 * time.Second,
		log:               log.With("module", "election"),
		revokeCh:          make(chan string, 1),
	}
}

// SetLockID 覆盖默认的 advisory lock ID（测试隔离用）。
func (e *Elector) SetLockID(id int64) {
	if id != 0 {
		e.lockID = id
	}
}

// IsLeader 返回当前是否持有租约。
func (e *Elector) IsLeader() bool { return e.isLeader.Load() }

// Token 返回当前 Fencing Token（非 Leader 时为 0）。
func (e *Elector) Token() int64 { return e.token.Load() }

// LeasePID 返回持锁连接的 PostgreSQL backend pid（测试用来模拟连接被杀）。
func (e *Elector) LeasePID() int64 { return e.leasePID.Load() }

// Revoke 请求当前任期立即退出 Active（被 Fence、DB 写拒绝时由调度器调用）。
// 非阻塞；仅在当前确实是 Leader 时生效。
func (e *Elector) Revoke(reason string) {
	if !e.isLeader.Load() {
		return
	}
	select {
	case e.revokeCh <- reason:
	default:
	}
}

// Run 阻塞运行选主循环，直到 ctx 取消。
func (e *Elector) Run(ctx context.Context, cb Callbacks) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := e.runLeasePoolLoop(ctx, cb); err != nil && ctx.Err() == nil {
			e.log.Warn("lease loop error, retrying", "err", err)
			if !sleepCtx(ctx, e.retryInterval) {
				return nil
			}
		}
	}
}

// runLeasePoolLoop 建立一个独立连接池（MaxConns=1），在其上循环尝试抢锁并维持任期。
func (e *Elector) runLeasePoolLoop(ctx context.Context, cb Callbacks) error {
	cfg, err := pgxpool.ParseConfig(e.dsn)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}
	// 独立连接池：MaxConns=1，且永不自动回收连接（租约绑定在具体连接/会话上）。
	cfg.MaxConns = 1
	cfg.MinConns = 0
	cfg.MaxConnIdleTime = 0
	cfg.MaxConnLifetime = 0
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = "miniflow-master-" + e.masterID

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("create lease pool: %w", err)
	}
	defer pool.Close()

	for {
		if ctx.Err() != nil {
			return nil
		}
		conn, err := pool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			e.log.Warn("acquire lease connection failed", "err", err)
			if !sleepCtx(ctx, e.retryInterval) {
				return nil
			}
			continue
		}

		// 尝试获取会话级 advisory lock（绑定到 conn 所在的 PG 会话）。
		var acquired bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", e.lockID).Scan(&acquired); err != nil {
			e.log.Warn("try advisory lock failed", "err", err)
			conn.Release()
			if !sleepCtx(ctx, e.retryInterval) {
				return nil
			}
			continue
		}
		if !acquired {
			// 其他 Master 持有锁：释放连接回到池中，等待下一轮重试。
			conn.Release()
			if !sleepCtx(ctx, e.retryInterval) {
				return nil
			}
			continue
		}

		// 抢锁成功：获取 Fencing Token 并推进 leader_epoch 守卫。
		token, err := e.activate(ctx, conn)
		if err != nil {
			e.log.Warn("activate after lock failed", "err", err)
			releaseConn(pool, conn, e.lockID)
			if !sleepCtx(ctx, e.retryInterval) {
				return nil
			}
			continue
		}

		var pid int64
		_ = conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid)
		e.leasePID.Store(pid)

		// 清理可能残留的旧 revoke 信号，避免新任期立刻被旧信号打断。
		select {
		case <-e.revokeCh:
		default:
		}

		e.setLeader(true, token)
		e.log.Info("acquired leadership", "token", token, "lock_pid", pid, "lock_id", e.lockID)

		termCtx, termCancel := context.WithCancel(ctx)
		cb.OnElected(termCtx, token)

		reason := e.serveTerm(ctx, conn)

		// 退出 Active：先取消任期上下文，等待任期 goroutine 全部退出，再释放锁。
		termCancel()
		cb.OnRevoked()
		e.setLeader(false, 0)
		e.leasePID.Store(0)
		releaseConn(pool, conn, e.lockID)
		e.log.Warn("stepped down from leadership", "reason", reason, "token", token)

		if ctx.Err() != nil {
			return nil
		}
		// 回到 Standby 循环继续抢锁（若是被 Fence，通常新 Master 正持锁，try_lock 会失败直到对方释放）。
	}
}

// activate 在持锁连接上取得 Token 并推进 leader_epoch。
func (e *Elector) activate(ctx context.Context, conn *pgxpool.Conn) (int64, error) {
	var token int64
	if err := conn.QueryRow(ctx, "SELECT nextval('fencing_token_seq')").Scan(&token); err != nil {
		return 0, fmt.Errorf("nextval fencing_token_seq: %w", err)
	}
	tag, err := conn.Exec(ctx, `
		UPDATE leader_epoch
		SET fencing_token = $1, holder = $2, updated_at = NOW()
		WHERE id = 1 AND fencing_token <= $1`, token, e.masterID)
	if err != nil {
		return 0, fmt.Errorf("bump leader_epoch: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return 0, fmt.Errorf("bump leader_epoch: unexpected rows affected %d", tag.RowsAffected())
	}
	return token, nil
}

// serveTerm 在任期内保持租约连接存活，并监听撤销信号；返回退出原因。
func (e *Elector) serveTerm(ctx context.Context, conn *pgxpool.Conn) string {
	ticker := time.NewTicker(e.keepaliveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return "context canceled"
		case reason := <-e.revokeCh:
			return "revoked: " + reason
		case <-ticker.C:
			// 持锁连接保活：SELECT 1。连接断开 => PG 已释放会话级 advisory lock => 必须退出 Active。
			pingCtx, cancel := context.WithTimeout(ctx, e.keepaliveTimeout)
			var one int
			err := conn.QueryRow(pingCtx, "SELECT 1").Scan(&one)
			cancel()
			if err != nil {
				return "lease connection lost: " + err.Error()
			}
		}
	}
}

func (e *Elector) setLeader(leader bool, token int64) {
	if leader {
		e.token.Store(token)
		e.isLeader.Store(true)
	} else {
		e.token.Store(0)
		e.isLeader.Store(false)
	}
	if e.OnChange != nil {
		e.OnChange(leader, token)
	}
}

// releaseConn 尽力解锁并强制关闭底层会话（会话关闭 = 锁一定释放）。
func releaseConn(pool *pgxpool.Pool, conn *pgxpool.Conn, lockID int64) {
	uctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _ = conn.Exec(uctx, "SELECT pg_advisory_unlock($1)", lockID)
	cancel()
	if raw := conn.Hijack(); raw != nil {
		_ = raw.Close(context.Background())
	}
	_ = pool
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
